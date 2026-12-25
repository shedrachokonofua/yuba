package orchestrator

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/creds"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/execution"
	"github.com/shedrachokonofua/yuba/internal/gitx"
	"github.com/shedrachokonofua/yuba/internal/ledger"
	"github.com/shedrachokonofua/yuba/internal/runner"
)

// ErrWIPBlocked indicates a stack cannot be applied because another worktree holds
// an active WIP lease or has an unmerged branch apply live in state.
var ErrWIPBlocked = errors.New("blocked by active WIP")

// ErrWIPDeferred indicates one or more stacks were intentionally deferred due to
// active (non-expired) WIP; CLI maps this typed outcome to exit code 2.
var ErrWIPDeferred = errors.New("deferred due to active WIP")

// ErrUpstreamDeferred indicates a migration was held back because its NixOS
// stack has unapplied work in this invocation. The CLI exits 2, as for WIP.
var ErrUpstreamDeferred = errors.New("deferred until its NixOS upstream is applied")

// ErrWIPExpired indicates a WIP lease has exceeded its configured TTL (>24h default)
// and must be resolved or renewed (`yuba wip renew`); escalates to exit code 1 (never auto-cleared).
var ErrWIPExpired = errors.New("WIP lease expired")

type Options struct {
	declined    map[string]bool // stacks whose approval was refused at the prompt
	proof       execution.Proof
	Mode        engine.Mode
	Fast        bool
	Targets     []string
	ForceLocal  bool
	ForceRemote bool
	Changed     bool
	SkipLocal   bool
	DeferWIP    bool
	WaitLease   time.Duration
	AllowAddrs  []string
	AckRevert   []string
	TakeWIP     bool
	IgnoreTTL   bool
	AutoApprove bool
	// OnPlan receives each stack's redacted plan as it is made.
	OnPlan func(stack string, sum *engine.PlanSummary)
	Out    io.Writer
	In     io.Reader
}

type Orchestrator struct {
	Cfg               *config.Config
	Store             ledger.Store
	Repo              *gitx.Repo
	LeasePollInterval time.Duration // defaults to 5s when <= 0
}

func (o *Orchestrator) pollInterval() time.Duration {
	if o.LeasePollInterval > 0 {
		return o.LeasePollInterval
	}
	return 5 * time.Second
}

func NewRunID() string {
	// The NixOS runner uses yuba-%i as its dynamic user name. Leave room
	// for both prefixes within 31 bytes while keeping 96 bits of entropy.
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "r_" + hex.EncodeToString(b[:])
}

func CurrentActor(repo *gitx.Repo) ledger.Actor {
	host, _ := os.Hostname()
	user := os.Getenv("USER")
	if user == "" {
		user = "unknown"
	}
	kind := os.Getenv("YUBA_ACTOR_KIND")
	if kind == "" {
		if os.Getenv("GITLAB_CI") != "" || os.Getenv("GITHUB_ACTIONS") != "" {
			kind = "ci"
		} else {
			kind = "human"
		}
	}
	return ledger.Actor{
		User:     user,
		Host:     host,
		Worktree: repo.BranchName(context.Background()),
		Kind:     kind,
	}
}

// RunStacks executes plan / apply / reconcile across one or more stacks in DAG order.
// Multi-stack runs interleave (plan A -> apply A -> plan B) and stop on first error.
func (o *Orchestrator) RunStacks(ctx context.Context, stackArgs []string, opts Options) (result error) {
	actor := CurrentActor(o.Repo)
	sha, _ := o.Repo.HeadSHA(ctx)
	ctx, inv := start(ctx, "invocation", fields{"repo": o.Cfg.RepoID, "mode": string(opts.Mode), "actor_kind": actor.Kind, "actor": actor.User, "host": actor.Host, "sha": sha, "changed": opts.Changed, "fast": opts.Fast, "target_count": len(opts.Targets), "allow_count": len(opts.AllowAddrs), "ack_count": len(opts.AckRevert), "take": opts.TakeWIP, "ignore_ttl": opts.IgnoreTTL, "auto_approve": opts.AutoApprove})
	var targets []string
	defer func() {
		if opts.Mode != engine.ModePlan && actor.Kind != "agent" {
			result = o.recordInvocation(ctx, inv, targets, actor, opts, result)
		}
		inv.finish(result)
	}()
	if opts.Out == nil {
		opts.Out = os.Stdout
	}
	cwd, _ := os.Getwd()
	var err error
	if opts.Changed {
		targets, err = o.SelectChangedStacks(ctx, stackArgs, opts.SkipLocal, opts.Out)
	} else if len(stackArgs) > 0 {
		targets, err = o.Cfg.ResolveOrder(stackArgs)
	} else if name := o.Cfg.StackAt(cwd); name != "" {
		targets = []string{name}
	} else {
		var changed []string
		if changed, err = o.Repo.ChangedFiles(ctx, o.Cfg.Git.Remote+"/"+o.Cfg.Git.Mainline); err == nil {
			targets, err = o.Cfg.DetectStacks(cwd, changed)
		}
	}
	if err != nil {
		return err
	}
	if opts.SkipLocal && !opts.Changed {
		filtered := targets[:0]
		for _, name := range targets {
			if o.Cfg.Stacks[name].Run == "local" {
				decision(ctx, name, "skipped", "local only")
				fmt.Fprintf(opts.Out, "stack %s: skipped (run: local, --skip-local)\n", name)
				continue
			}
			filtered = append(filtered, name)
		}
		targets = filtered
	}
	// Asked for by name, a preview-only stack is refused before anything runs.
	if opts.Mode != engine.ModePlan && !opts.Changed && len(stackArgs) > 0 {
		for _, name := range targets {
			if o.Cfg.Stacks[name].PreviewOnly() {
				return fmt.Errorf("stack %s: %w", name, engine.ErrPreviewOnly)
			}
		}
	}
	inv.set("selected_count", len(targets))
	if len(targets) == 0 {
		inv.set("outcome", "skipped")
		fmt.Fprintln(opts.Out, "yuba: all stacks up to date — nothing to do")
		return nil
	}
	var deferredWIP, waiting []string
	var preflightErrs []error
	opts.declined = map[string]bool{}
	failedStacks := map[string]error{}
	var firstHardErr error

	order := targets
	selected := toSet(targets)
	// Selection is a snapshot. Revisit skipped descendants after the actual
	// upstream outcomes, keeping --skip-local and explicit stack scope intact.
	if opts.Changed && opts.Mode != engine.ModePlan {
		candidates := stackArgs
		if len(candidates) == 0 {
			candidates = o.Cfg.StackNames()
		}
		order, err = o.Cfg.ResolveOrder(candidates)
		if err != nil {
			return err
		}
	}
	for _, stName := range order {
		st := o.Cfg.Stacks[stName]
		if !selected[stName] {
			if opts.SkipLocal && st.Run == "local" {
				continue
			}
			revisit := false
			for _, dep := range st.DependsOn {
				if selected[dep] {
					revisit = true
					break
				}
			}
			if !revisit {
				continue
			}
			needs, reason, err := o.stackNeedsRun(ctx, stName, sha, false, nil)
			if err != nil {
				return err
			}
			if !needs {
				continue
			}
			selected[stName] = true
			targets = append(targets, stName)
			inv.set("selected_count", len(targets))
			decision(ctx, stName, "selected", reason)
			fmt.Fprintf(opts.Out, "stack %s: selected after upstream run (%s)\n", stName, reason)
		}
		// Picked up by change detection, it must not stop the other stacks.
		if opts.Mode != engine.ModePlan && st.PreviewOnly() {
			decision(ctx, stName, "skipped", "preview only")
			fmt.Fprintf(opts.Out, "⚠ stack %s: not applied: %v\n", stName, engine.ErrPreviewOnly)
			continue
		}
		var failedDep string
		for _, dep := range st.DependsOn {
			if _, failed := failedStacks[dep]; failed {
				failedDep = dep
				break
			}
		}
		if failedDep != "" {
			decision(ctx, stName, "skipped", "failed dependency")
			depErr := fmt.Errorf("skipped because upstream stack %s failed", failedDep)
			fmt.Fprintf(opts.Out, "✗ stack %s: %v\n", stName, depErr)
			failedStacks[stName] = depErr
			continue
		}

		if st.Engine == "goose" && opts.Mode != engine.ModePlan {
			why, err := o.upstreamHeld(ctx, st.Goose.ActivationStack, sha, deferredWIP, opts)
			if err != nil {
				return err
			}
			if why != "" {
				decision(ctx, stName, "skipped", "deferred dependency")
				fmt.Fprintf(opts.Out, "⚠ stack %s: deferred because upstream %s %s\n", stName, st.Goose.ActivationStack, why)
				waiting = append(waiting, stName)
				continue
			}
		}

		if err := ctx.Err(); err != nil {
			return err
		}
		if err := o.runOneStack(ctx, stName, opts); err != nil {
			if errors.Is(err, ErrUpstreamDeferred) {
				fmt.Fprintf(opts.Out, "⚠ stack %s: %v\n", stName, err)
				waiting = append(waiting, stName)
				continue
			}
			if errors.Is(err, engine.ErrPreflightBlocked) {
				wrapped := fmt.Errorf("stack %s: %w", stName, err)
				fmt.Fprintf(opts.Out, "⚠ %v\n", wrapped)
				failedStacks[stName] = wrapped
				preflightErrs = append(preflightErrs, wrapped)
				continue
			}
			if opts.DeferWIP && errors.Is(err, ErrWIPDeferred) && !errors.Is(err, ErrWIPExpired) {
				fmt.Fprintf(opts.Out, "⚠ stack %s: deferred (--defer-wip): %v\n", stName, err)
				deferredWIP = append(deferredWIP, stName)
				continue
			}
			wrapped := fmt.Errorf("stack %s: %w", stName, err)
			if !opts.DeferWIP {
				return wrapped
			}
			fmt.Fprintf(opts.Out, "✗ %v\n", wrapped)
			failedStacks[stName] = wrapped
			if firstHardErr == nil {
				firstHardErr = wrapped
			}
		}
	}
	if len(deferredWIP) > 0 {
		fmt.Fprintf(opts.Out, "⚠ yuba: deferred %d WIP-affected stack(s): %s\n", len(deferredWIP), strings.Join(deferredWIP, ", "))
	}
	if firstHardErr != nil {
		return firstHardErr
	}
	var deferred []error
	if len(deferredWIP) > 0 {
		deferred = append(deferred, fmt.Errorf("%w: %d stack(s) deferred (%s)", ErrWIPDeferred, len(deferredWIP), strings.Join(deferredWIP, ", ")))
	}
	if len(waiting) > 0 {
		deferred = append(deferred, fmt.Errorf("%w: %s", ErrUpstreamDeferred, strings.Join(waiting, ", ")))
	}
	deferred = append(deferred, preflightErrs...)
	return errors.Join(deferred...)
}

// upstreamHeld says why this invocation left a NixOS stack unapplied, if it
// did. Its host may still run an older verified generation, and a migration
// must not go ahead of the activation that was put off.
func (o *Orchestrator) upstreamHeld(ctx context.Context, name, headSHA string, deferred []string, opts Options) (string, error) {
	switch {
	case slices.Contains(deferred, name):
		return "was deferred", nil
	case opts.declined[name]:
		return "was declined", nil
	case !opts.SkipLocal || o.Cfg.Stacks[name].Run != "local":
		return "", nil
	}
	dirty, err := o.Repo.IsDirty(ctx)
	if err != nil {
		return "", err
	}
	var files []string
	if dirty {
		if files, err = o.Repo.ChangedFiles(ctx, headSHA); err != nil {
			return "", err
		}
	}
	needs, reason, err := o.stackNeedsRun(ctx, name, headSHA, dirty, files)
	if err != nil || !needs {
		return "", err
	}
	return "was skipped with work waiting (" + reason + ")", nil
}

// migrationHeld refuses new migrations while this checkout holds NixOS changes
// that the verified host does not run. A plan without migrations only reads
// back the database, so it stays available on its own.
func (o *Orchestrator) migrationHeld(ctx context.Context, st config.StackConfig, sum *engine.PlanSummary, headSHA string, actor ledger.Actor) error {
	if st.Engine != "goose" || sum.IsNoOp() {
		return nil
	}
	name := st.Goose.ActivationStack
	head, _, err := o.Store.GetHead(ctx, name)
	if err != nil {
		return fmt.Errorf("read upstream %s: %w", name, err)
	}
	applied := head.ConvergedSHA()
	if head.WIP != nil {
		// Another worktree's WIP passed the guards only because the host runs
		// the same generation as mainline.
		applied = head.LastMainlineSHA
		if sameWorktree(head.WIP.Holder, actor) {
			applied = head.WIP.SnapshotSHA
		}
	}
	tree, err := o.Repo.WorktreeTree(ctx, headSHA)
	if err != nil {
		return err
	}
	files, err := o.Repo.DiffFilesBetween(ctx, applied, tree)
	if err != nil {
		return fmt.Errorf("%w: cannot compare %s with its applied revision %q", ErrUpstreamDeferred, name, shortSHA(applied))
	}
	for _, f := range files {
		if o.Cfg.StackMatchesFile(name, f) {
			return fmt.Errorf("%w: %s differs from its applied revision %s (%s)", ErrUpstreamDeferred, name, shortSHA(applied), f)
		}
	}
	return nil
}

// SelectChangedStacks inspects each stack's S3 ledger head against HEAD (and working tree if dirty)
// and returns only the stacks that need work, in topological DAG order.
func (o *Orchestrator) SelectChangedStacks(ctx context.Context, stackArgs []string, skipLocal bool, out io.Writer) ([]string, error) {
	if out == nil {
		out = io.Discard
	}
	candidates := stackArgs
	if len(candidates) == 0 {
		candidates = o.Cfg.StackNames()
	}
	ordered, err := o.Cfg.ResolveOrder(candidates)
	if err != nil {
		return nil, err
	}
	headSHA, err := o.Repo.HeadSHA(ctx)
	if err != nil {
		return nil, err
	}
	dirty, err := o.Repo.IsDirty(ctx)
	if err != nil {
		return nil, err
	}
	var dirtyFiles []string
	if dirty {
		if dirtyFiles, err = o.Repo.ChangedFiles(ctx, headSHA); err != nil {
			return nil, err
		}
	}

	var selected []string
	for _, name := range ordered {
		st := o.Cfg.Stacks[name]
		needs, reason, err := o.stackNeedsRun(ctx, name, headSHA, dirty, dirtyFiles)
		if err != nil {
			return nil, err
		}
		if skipLocal && st.Run == "local" {
			decision(ctx, name, "skipped_local", reason)
			if needs {
				fmt.Fprintf(out, "⚠ stack %s: skipped (run: local, --skip-local) — has unapplied watched changes (%s); downstream stacks will plan against currently deployed state\n", name, reason)
			} else {
				fmt.Fprintf(out, "stack %s: skipped (run: local, --skip-local, %s)\n", name, reason)
			}
			continue
		}
		if needs {
			fmt.Fprintf(out, "stack %s: selected (%s)\n", name, reason)
			decision(ctx, name, "selected", reason)
			selected = append(selected, name)
		} else {
			decision(ctx, name, "skipped", reason)
			fmt.Fprintf(out, "stack %s: skipped (%s)\n", name, reason)
		}
	}
	return selected, nil
}

func (o *Orchestrator) stackNeedsRun(ctx context.Context, name, headSHA string, dirty bool, dirtyFiles []string) (bool, string, error) {
	head, _, herr := o.Store.GetHead(ctx, name)
	if errors.Is(herr, ledger.ErrNotFound) {
		return true, "not yet in ledger", nil
	}
	if herr != nil {
		return false, "", fmt.Errorf("read ledger head for %s: %w", name, herr)
	}
	if head.Intent != nil {
		return true, "interrupted apply", nil
	}
	if head.PendingAudit != nil {
		return true, "pending audit", nil
	}
	if head.RecoveryDebt != "" {
		if engine.PausesOnFailure(o.Cfg.Stacks[name].Engine) {
			return o.pausedRetryNeedsRun(ctx, name, head, headSHA, dirty, dirtyFiles)
		}
		return true, fmt.Sprintf("recovery debt: %s", head.RecoveryDebt), nil
	}
	if head.WIP != nil {
		return true, "active WIP lease", nil
	}
	if head.Targeted {
		return true, "previous targeted run", nil
	}
	// Downstream invalidation: if any upstream dependency's live outputs changed since we last converged, re-select.
	for _, dep := range o.Cfg.Stacks[name].DependsOn {
		consumed := head.ConsumedUpstreamOutputs[dep]
		depHead, _, derr := o.Store.GetHead(ctx, dep)
		if errors.Is(derr, ledger.ErrNotFound) {
			if consumed != "" {
				return true, fmt.Sprintf("upstream %s missing", dep), nil
			}
			continue
		}
		if derr != nil {
			return false, "", fmt.Errorf("read upstream %s: %w", dep, derr)
		}
		if depHead.Intent != nil || depHead.RecoveryDebt != "" {
			return true, fmt.Sprintf("upstream %s requires recovery", dep), nil
		}
		if depHead.LiveOutputsSHA256 != consumed {
			return true, fmt.Sprintf("upstream %s outputs changed (%s -> %s)", dep, shortSHA(consumed), shortSHA(depHead.LiveOutputsSHA256)), nil
		}
	}
	baseSHA := head.ConvergedSHA()
	if baseSHA == "" {
		baseSHA = head.LastMainlineSHA
	}
	if baseSHA == "" {
		return true, "no converged SHA in ledger", nil
	}
	if baseSHA == headSHA {
		if dirty && o.Cfg.StackMatchesAny(name, dirtyFiles) {
			return true, fmt.Sprintf("uncommitted changes at %s", shortSHA(headSHA)), nil
		}
		return false, fmt.Sprintf("already converged at %s", shortSHA(headSHA)), nil
	}
	files, derr := o.Repo.DiffFilesBetween(ctx, baseSHA, headSHA)
	if derr != nil && head.LastMainlineSHA != "" && head.LastMainlineSHA != baseSHA {
		baseSHA = head.LastMainlineSHA
		files, derr = o.Repo.DiffFilesBetween(ctx, baseSHA, headSHA)
	}
	if derr != nil {
		return true, fmt.Sprintf("cannot diff %s..%s locally; running conservatively", shortSHA(baseSHA), shortSHA(headSHA)), nil
	}
	if dirty {
		files = append(files, dirtyFiles...)
	}
	if o.Cfg.StackMatchesAny(name, files) {
		return true, fmt.Sprintf("changed since %s", shortSHA(baseSHA)), nil
	}
	return false, fmt.Sprintf("no changes since %s", shortSHA(baseSHA)), nil
}

// pausedRetryNeedsRun keeps commit-confirm engines paused after a failed apply
// until a new commit changes the stack's watched files (or an operator runs it
// explicitly without --changed). When git cannot diff locally, it fails closed.
func (o *Orchestrator) pausedRetryNeedsRun(ctx context.Context, name string, head *ledger.Head, headSHA string, dirty bool, dirtyFiles []string) (bool, string, error) {
	attempted := head.LastAttemptedSHA
	if attempted == "" {
		return false, fmt.Sprintf("paused after failed apply (%s); run `yuba apply %s` explicitly to retry", head.RecoveryDebt, name), nil
	}
	if attempted == headSHA {
		if dirty && o.Cfg.StackMatchesAny(name, dirtyFiles) {
			return true, fmt.Sprintf("uncommitted changes since failed apply at %s", shortSHA(headSHA)), nil
		}
		return false, fmt.Sprintf("paused after failed apply at %s (%s); run `yuba apply %s` explicitly to retry", shortSHA(attempted), head.RecoveryDebt, name), nil
	}
	files, derr := o.Repo.DiffFilesBetween(ctx, attempted, headSHA)
	if derr != nil {
		return false, fmt.Sprintf("paused after failed apply at %s (cannot diff %s..%s locally; run `yuba apply %s` explicitly to retry)", shortSHA(attempted), shortSHA(attempted), shortSHA(headSHA), name), nil
	}
	if dirty {
		files = append(files, dirtyFiles...)
	}
	if o.Cfg.StackMatchesAny(name, files) {
		return true, fmt.Sprintf("changed since failed apply at %s", shortSHA(attempted)), nil
	}
	return false, fmt.Sprintf("paused after failed apply at %s (no changes since failure; run `yuba apply %s` explicitly to retry)", shortSHA(attempted), name), nil
}

// waitForLeaseClear polls the stack's S3 lease until it clears or expires, up to waitDur.
// Returns (waited, nil) once clear, or an error if the timeout or context expires first.
func (o *Orchestrator) waitForLeaseClear(ctx context.Context, stackName string, waitDur time.Duration, out io.Writer) (bool, error) {
	deadline := time.Now().Add(waitDur)
	waited := false
	lastRunID := ""
	for {
		l, _, err := o.Store.GetLease(ctx, stackName)
		if errors.Is(err, ledger.ErrNotFound) || (err == nil && !time.Now().UTC().Before(l.ExpiresAt)) {
			return waited, nil
		}
		if err != nil {
			return waited, err
		}
		if time.Now().After(deadline) {
			return waited, fmt.Errorf("%w by %s/%s (run %s, timed out after waiting %s)",
				ledger.ErrLeaseHeld, l.Holder.Host, l.Holder.Worktree, l.RunID, waitDur)
		}
		if l.RunID != lastRunID {
			fmt.Fprintf(out, "stack %s: waiting for lease held by %s/%s (run %s, up to %s)...\n",
				stackName, l.Holder.Host, l.Holder.Worktree, l.RunID, time.Until(deadline).Round(time.Second))
			lastRunID = l.RunID
		}
		waited = true
		sleep := o.pollInterval()
		if rem := time.Until(deadline); rem < sleep {
			sleep = rem
		}
		if sleep <= 0 {
			sleep = 10 * time.Millisecond
		}
		select {
		case <-ctx.Done():
			return waited, ctx.Err()
		case <-time.After(sleep):
		}
	}
}

func (o *Orchestrator) runOneStack(ctx context.Context, stackName string, opts Options) (result error) {
	ctx, span := start(ctx, "stack", fields{"stack": stackName})
	defer func() {
		if result != nil && span.Data["reason"] == nil {
			for i := len(span.records) - 1; i >= 0; i-- {
				p := span.records[i]
				if p.Parent == span.ID && p.Data["outcome"] == "failed" {
					span.set("failed_phase", p.Name)
					break
				}
			}
		}
		span.finish(result)
	}()
	st := o.Cfg.Stacks[stackName]
	actor := CurrentActor(o.Repo)

	// Advisory agent policy: agents plan, humans approve.
	span.set("engine", st.Engine)
	if actor.Kind == "agent" && opts.Mode != engine.ModePlan {
		span.set("reason", "agent_policy")
		return errors.New("YUBA_ACTOR_KIND=agent is restricted to plan-only (agents plan, humans approve)")
	}

	runnerName, runnerCfg, err := o.Cfg.EffectiveRunner(stackName, opts.ForceLocal, opts.ForceRemote)
	if err != nil {
		return err
	}

	span.set("runner", runnerName)
	headSHA, err := o.Repo.HeadSHA(ctx)
	if err != nil {
		return err
	}
	dirty, err := o.Repo.IsDirty(ctx)
	if err != nil {
		return err
	}

	// Best-effort fetch mainline so ancestry checks are current.
	_ = o.Repo.FetchMainline(ctx, o.Cfg.Git.Remote, o.Cfg.Git.Mainline)
	mainlineSHA, _ := o.Repo.MainlineSHA(ctx, o.Cfg.Git.Remote, o.Cfg.Git.Mainline)

	// Verify external input repos (charts/modules).
	var inputPins []ledger.InputPin
	for _, inp := range st.Inputs {
		inpPath := inp.Path
		if !filepath.IsAbs(inpPath) {
			inpPath = filepath.Join(o.Cfg.RepoRoot, inpPath)
		}
		ir := gitx.Open(inpPath)
		isha, ierr := ir.HeadSHA(ctx)
		if ierr != nil {
			return fmt.Errorf("input repo %s: %w", inp.Path, ierr)
		}
		idirty, _ := ir.IsDirty(ctx)
		if idirty && inp.MustBeClean() && opts.Mode != engine.ModePlan {
			return fmt.Errorf("input repo %s has uncommitted changes (require_clean: true)", inp.Path)
		}
		inputPins = append(inputPins, ledger.InputPin{Path: inp.Path, SHA: isha, Dirty: idirty})
	}

	// If another actor holds the lease and --wait-lease is configured, wait for it
	// to clear, then re-evaluate --changed so we skip duplicate runs if they already applied HEAD.
	if opts.Mode != engine.ModePlan && opts.WaitLease > 0 {
		endWait := phase(ctx, "lease_wait")
		waited, werr := o.waitForLeaseClear(ctx, stackName, opts.WaitLease, opts.Out)
		endWait(werr)
		span.set("waited", waited)
		if werr != nil {
			return werr
		}
		if opts.Changed {
			var dirtyFiles []string
			if dirty {
				if dirtyFiles, err = o.Repo.ChangedFiles(ctx, headSHA); err != nil {
					return err
				}
			}
			needs, reason, nerr := o.stackNeedsRun(ctx, stackName, headSHA, dirty, dirtyFiles)
			if nerr != nil {
				return nerr
			}
			if !needs {
				span.set("outcome", "skipped")
				if waited {
					fmt.Fprintf(opts.Out, "stack %s: skipped after waiting for lease (%s)\n", stackName, reason)
				} else {
					fmt.Fprintf(opts.Out, "stack %s: skipped (%s)\n", stackName, reason)
				}
				return nil
			}
		}
	}

	if opts.Mode != engine.ModePlan {
		opts.proof, err = execution.Capture(ctx, o.Store, stackName, st.DependsOn)
		if err != nil {
			return err
		}
		opts.proof.Inputs = inputPins
		opts.proof.InvocationID = span.Trace
		opts.proof.CIJob = os.Getenv("CI_JOB_ID")
		opts.proof.CIPipeline = os.Getenv("CI_PIPELINE_ID")
		for _, v := range opts.AllowAddrs {
			opts.proof.Bypasses = append(opts.proof.Bypasses, "allow:"+v)
		}
		for _, v := range opts.AckRevert {
			opts.proof.Bypasses = append(opts.proof.Bypasses, "ack-revert:"+v)
		}
		if opts.TakeWIP {
			opts.proof.Bypasses = append(opts.proof.Bypasses, "take")
		}
		if opts.IgnoreTTL {
			opts.proof.Bypasses = append(opts.proof.Bypasses, "ignore-ttl")
		}
		if opts.ForceLocal {
			opts.proof.Bypasses = append(opts.proof.Bypasses, "local")
		}
	}
	// Read ledger head & enforce ancestry + WIP + upstream output-divergence guards.
	head, _, err := o.Store.GetHead(ctx, stackName)
	if errors.Is(err, ledger.ErrNotFound) {
		head = &ledger.Head{Stack: stackName, Resources: map[string]ledger.ResourceProvenance{}}
	} else if err != nil {
		return err
	}

	stateBucket := st.StateBucket
	if stateBucket == "" {
		stateBucket = o.Cfg.Ledger.Bucket
	}
	if st.StateKey != "" && head.StateFingerprint != "" {
		if liveFP, ferr := o.Store.HeadObjectFingerprint(ctx, stateBucket, st.StateKey); ferr == nil && liveFP != "" && liveFP != head.StateFingerprint {
			span.set("drift", true)
			fmt.Fprintf(opts.Out, "⚠ out-of-band drift: state moved outside yuba (%s -> %s); run `yuba ledger repair %s` after reviewing\n",
				head.StateFingerprint, liveFP, stackName)
		}
	}

	if head.WIP != nil {
		span.set("wip_age_s", int(time.Since(head.WIP.Since).Seconds()))
		span.set("wip_host", head.WIP.Holder.Host)
		span.set("wip_sha", head.WIP.SnapshotSHA)
	}
	span.set("previous_targeted", head.Targeted)
	endGuard := phase(ctx, "guards")
	wipAutoCleared, err := o.validateStackGuards(ctx, stackName, st, head, headSHA, mainlineSHA, actor, opts)
	opts.proof.WIPResolved = wipAutoCleared
	endGuard(err)
	if err != nil {
		return err
	}

	// Auto-WIP detection: dirty tree OR commit not yet merged into remote mainline.
	onMainline := false
	if mainlineSHA != "" {
		if ok, aerr := o.Repo.IsAncestor(ctx, headSHA, mainlineSHA); aerr == nil {
			onMainline = ok
		}
	} else if actor.Kind == "ci" && !dirty {
		onMainline = true
	} else {
		onMainline = o.Repo.RemoteHasCommit(ctx, o.Cfg.Git.Remote, headSHA)
	}
	isWIP := dirty || !onMainline
	if opts.Mode == engine.ModeReconcile && (isWIP || (mainlineSHA != "" && headSHA != mainlineSHA)) {
		return fmt.Errorf("reconcile requires clean HEAD == %s/%s (got %s dirty=%v)", o.Cfg.Git.Remote, o.Cfg.Git.Mainline, shortSHA(headSHA), dirty)
	}

	runID := NewRunID()
	span.set("run_id", runID)
	span.set("wip", isWIP)
	span.set("dirty", dirty)
	span.set("sha", headSHA)
	wipRef := o.Cfg.Git.WIP.RefPrefix + stackName + "/" + runID
	fmt.Fprintf(opts.Out, "stack: %s  engine: %s  mode: %s  runner: %s  run: %s\n", stackName, st.Engine, opts.Mode, runnerName, runID)

	// Remote execution path (v2 SSH + systemd template unit).
	if runnerCfg != nil {
		var snap *gitx.SnapshotResult
		if isWIP && opts.Mode == engine.ModePatch {
			fmt.Fprintf(opts.Out, "⚠ wip: dirty/unmerged tree — snapshotting to %s\n", wipRef)
			snap, err = o.Repo.CreateWorktreeSnapshot(ctx, fmt.Sprintf("yuba wip %s (%s/%s)", stackName, actor.Host, actor.Worktree), o.Cfg.Git.WIP.Scan)
			if err != nil {
				return err
			}
			if err := o.Repo.PushWIPRef(ctx, o.Cfg.Git.Remote, wipRef, snap.CommitSHA); err != nil {
				return fmt.Errorf("push WIP snapshot %s: %w", wipRef, err)
			}
		}
		if opts.Mode != engine.ModePlan {
			rev := headSHA
			if snap != nil {
				rev = snap.CommitSHA
			}
			opts.proof.InputDigest = o.digest(ctx, stackName, rev)
		}
		return o.runRemote(ctx, stackName, st, *runnerCfg, runID, actor, headSHA, head.FailedPlanSHA256, snap, isWIP, wipRef, opts)
	}

	var dirtyFiles []string
	if dirty {
		if dirtyFiles, err = o.Repo.ChangedFiles(ctx, headSHA); err != nil {
			return err
		}
	}

	// Local execution path (snapshot published under lease after re-validating guards).
	return o.runLocal(ctx, stackName, st, runID, actor, headSHA, mainlineSHA, head.FailedPlanSHA256, dirty, dirtyFiles, isWIP, wipRef, opts)
}

// External repositories require their own proof. Fall back to ancestry
// whenever they exist or the Git snapshot is unavailable.
func (o *Orchestrator) digest(ctx context.Context, stack, rev string) string {
	st := o.Cfg.Stacks[stack]
	if len(st.Inputs) > 0 || st.Engine != "tofu" || st.Dir == "" {
		return ""
	}
	hash, err := o.Repo.InputDigest(ctx, rev, o.inputOf(stack))
	if err != nil {
		return ""
	}
	return hash
}

func (o *Orchestrator) inputOf(stack string) func(path string) bool {
	dir := strings.Trim(filepath.ToSlash(filepath.Clean(o.Cfg.Stacks[stack].Dir)), "/")
	return func(path string) bool {
		return o.Cfg.StackMatchesFile(stack, path) || dir == "." || strings.HasPrefix(path, dir+"/")
	}
}

func (o *Orchestrator) equivalent(ctx context.Context, name, digest, main, head string) bool {
	if digest == "" || main == "" || head == "" {
		return false
	}
	return o.digest(ctx, name, main) == digest && (head == main || o.digest(ctx, name, head) == digest)
}

// WIPResolvedOnMainline reports whether both revisions contain the content of the
// lease's snapshot. Otherwise it says why not.
func (o *Orchestrator) WIPResolvedOnMainline(ctx context.Context, stack string, ledgerHead *ledger.Head, main, head string) (bool, string) {
	wip := ledgerHead.WIP
	if wip == nil {
		return false, ""
	}
	if main == "" {
		return false, "mainline is unknown"
	}
	if len(o.Cfg.Stacks[stack].Inputs) > 0 {
		return false, "the stack has inputs from other repositories"
	}
	if o.wipMatches(ctx, stack, wip, main, head) {
		return true, ""
	}
	if err := o.wipContained(ctx, stack, ledgerHead, main, head); err != nil {
		return false, err.Error()
	}
	return true, ""
}

// wipContained compares content, file by file: merging the snapshot's change into
// a revision that has it changes nothing. The change is counted from before the
// snapshot could land. From a landed commit there would be nothing left to look
// for, and a change that was reverted would look resolved. The fork point is before
// a landing by merge commit. After a fast-forward it is not, but then the stack
// changed since its last mainline apply, and the change is counted from there.
func (o *Orchestrator) wipContained(ctx context.Context, stack string, ledgerHead *ledger.Head, main, head string) error {
	wip := ledgerHead.WIP
	if ledgerHead.LastMainlineSHA == "" {
		return errors.New("no mainline apply is recorded to compare from")
	}
	if err := o.Repo.EnsureCommit(ctx, o.Cfg.Git.Remote, wip.SnapshotRef, wip.SnapshotSHA); err != nil {
		return fmt.Errorf("cannot read the snapshot: %w", err)
	}
	fork, err := o.Repo.ForkPoint(ctx, main, wip.SnapshotSHA)
	if err != nil {
		return fmt.Errorf("cannot find where the snapshot left mainline: %w", err)
	}
	applied, err := o.Repo.MergeBase(ctx, fork, ledgerHead.LastMainlineSHA)
	if err != nil {
		return fmt.Errorf("cannot find where the snapshot left mainline: %w", err)
	}
	base, err := o.inputs(ctx, stack, fork)
	if err != nil {
		return err
	}
	atApply, err := o.inputs(ctx, stack, applied)
	if err != nil {
		return err
	}
	if !maps.Equal(base, atApply) {
		base = atApply
	}
	snapshot, err := o.inputs(ctx, stack, wip.SnapshotSHA)
	if err != nil {
		return err
	}
	changed := map[string]bool{}
	for _, side := range []map[string]gitx.TreeEntry{base, snapshot} {
		for path := range side {
			if base[path] != snapshot[path] {
				changed[path] = true
			}
		}
	}
	if len(changed) == 0 {
		return errors.New("the snapshot changes nothing that could be looked for")
	}
	// An empty digest means that equal files do not prove an equal stack.
	if o.digest(ctx, stack, wip.SnapshotSHA) == "" {
		return errors.New("the snapshot's inputs cannot be compared")
	}
	revs := []string{main}
	if head != main {
		revs = append(revs, head)
	}
	for _, rev := range revs {
		if o.digest(ctx, stack, rev) == "" {
			return fmt.Errorf("the inputs of %s cannot be compared", shortSHA(rev))
		}
		current, err := o.inputs(ctx, stack, rev)
		if err != nil {
			return err
		}
		for _, path := range slices.Sorted(maps.Keys(changed)) {
			if err := o.landed(ctx, current[path], base[path], snapshot[path]); err != nil {
				return fmt.Errorf("%s in %s: %w", path, shortSHA(rev), err)
			}
		}
	}
	return nil
}

// landed returns nil when current has the change from base to snapshot. An entry
// without a mode is a file that does not exist.
func (o *Orchestrator) landed(ctx context.Context, current, base, snapshot gitx.TreeEntry) error {
	if current == snapshot {
		return nil
	}
	if !current.Regular() || !base.Regular() || !snapshot.Regular() || current.Mode != snapshot.Mode {
		return errors.New("differs from the snapshot and cannot be merged")
	}
	nothing, err := o.Repo.MergeAddsNothing(ctx, current.ID, base.ID, snapshot.ID)
	if err == nil && !nothing {
		err = errors.New("does not contain the snapshot's change")
	}
	return err
}

func (o *Orchestrator) inputs(ctx context.Context, stack, rev string) (map[string]gitx.TreeEntry, error) {
	entries, err := o.Repo.Inputs(ctx, rev, o.inputOf(stack))
	if err != nil {
		return nil, err
	}
	byPath := make(map[string]gitx.TreeEntry, len(entries))
	for _, e := range entries {
		byPath[e.Path] = e
	}
	return byPath, nil
}

// wipMatches reports whether both revisions are exactly the snapshot.
func (o *Orchestrator) wipMatches(ctx context.Context, stack string, wip *ledger.WIPLease, main, head string) bool {
	if wip.InputDigest != "" {
		return o.equivalent(ctx, stack, wip.InputDigest, main, head)
	}
	// Legacy leases may have only a tree ID. Never infer landing from a
	// matching message, patch-id, or the ancestry of a dirty snapshot's base.
	if wip.TreeID == "" {
		return false
	}
	if mainTree, err := o.Repo.TreeID(ctx, main); err == nil && mainTree == wip.TreeID {
		headTree, err := o.Repo.TreeID(ctx, head)
		return err == nil && headTree == mainTree
	}
	// Older leases still have a Git tree object when the snapshot is available.
	if d := o.digest(ctx, stack, wip.TreeID); d != "" && o.equivalent(ctx, stack, d, main, head) {
		return true
	}
	if wip.BaseSHA != "" {
		if tree, e := o.Repo.TreeID(ctx, wip.BaseSHA); e == nil && tree == wip.TreeID {
			a, _ := o.Repo.IsAncestor(ctx, wip.BaseSHA, main)
			b, _ := o.Repo.IsAncestor(ctx, wip.BaseSHA, head)
			return a && b
		}
	}
	return false
}

func (o *Orchestrator) validateStackGuards(
	ctx context.Context,
	stackName string,
	st config.StackConfig,
	head *ledger.Head,
	headSHA, mainlineSHA string,
	actor ledger.Actor,
	opts Options,
) (bool, error) {
	wipAutoCleared := false
	resolved, unresolved := o.WIPResolvedOnMainline(ctx, stackName, head, mainlineSHA, headSHA)
	if resolved {
		head.WIP = nil
		wipAutoCleared = true
	}
	if opts.Mode == engine.ModePlan {
		return wipAutoCleared, nil
	}

	now := time.Now().UTC()
	ackSet := toSet(opts.AckRevert)

	// 1. Ancestry check against last_mainline_sha.
	if head.LastMainlineSHA != "" && len(ackSet) == 0 {
		ok, aerr := o.Repo.IsAncestor(ctx, head.LastMainlineSHA, headSHA)
		if aerr != nil || !ok {
			current(ctx).set("reason", "ancestry")
			return false, fmt.Errorf("blocked: HEAD (%s) does not contain last mainline commit %s.\n  Run `git pull --rebase` (or pass --ack-revert=<addr> to intentionally roll back)",
				shortSHA(headSHA), shortSHA(head.LastMainlineSHA))
		}
	}
	// 2. WIP lease collision check (expired WIP escalates to ErrWIPExpired -> exit 1; never auto-cleared).
	if head.WIP != nil && !sameWorktree(head.WIP.Holder, actor) && !opts.TakeWIP {
		current(ctx).set("reason", "wip_lease")
		current(ctx).set("wip_unresolved", unresolved)
		age := now.Sub(head.WIP.Since).Round(time.Second)
		if head.WIP.IsExpired(now) {
			return false, fmt.Errorf("%w (%w): WIP lease on %s held by %s/%s expired (age %s, ref %s): %s; merge it to %s, run `yuba wip renew %s`, or `yuba wip drop %s`",
				ErrWIPExpired, ErrWIPBlocked, stackName, head.WIP.Holder.Host, head.WIP.Holder.Worktree, age, head.WIP.SnapshotRef, unresolved, o.Cfg.Git.Mainline, stackName, stackName)
		}
		if actor.Kind == "ci" || opts.DeferWIP {
			return false, fmt.Errorf("%w (%w): active WIP lease on %s held by %s/%s (age %s, ref %s): %s; merge to %s to converge",
				ErrWIPDeferred, ErrWIPBlocked, stackName, head.WIP.Holder.Host, head.WIP.Holder.Worktree, age, head.WIP.SnapshotRef, unresolved, o.Cfg.Git.Mainline)
		}
		return false, fmt.Errorf("%w (%w): active WIP lease held by %s/%s (since %s, ref %s).\n  Run `yuba resume %s`, `yuba wip drop %s`, or `--take`",
			ErrWIPDeferred, ErrWIPBlocked, head.WIP.Holder.Host, head.WIP.Holder.Worktree, head.WIP.Since.Format(time.RFC3339), head.WIP.SnapshotRef, stackName, stackName)
	}
	// 3. Unmerged feature-branch apply check (guards LastAppliedSHA != LastMainlineSHA even without head.WIP).
	if head.LastAppliedSHA != "" && head.LastAppliedSHA != head.LastMainlineSHA && !opts.TakeWIP && len(ackSet) == 0 {
		sameOwner := head.LastAppliedBy != nil && sameWorktree(*head.LastAppliedBy, actor)
		if !sameOwner {
			ok, aerr := o.Repo.IsAncestor(ctx, head.LastAppliedSHA, headSHA)
			if (aerr != nil || !ok) && !wipAutoCleared && !o.equivalent(ctx, stackName, head.AppliedDigest, mainlineSHA, headSHA) {
				current(ctx).set("reason", "unmerged_commit")
				owner := "another worktree"
				if head.LastAppliedBy != nil {
					owner = fmt.Sprintf("%s/%s", head.LastAppliedBy.Host, head.LastAppliedBy.Worktree)
				}
				return false, fmt.Errorf("%w (%w): live state is at unmerged commit %s (applied by %s), which is not in HEAD (%s); merge it to %s or pass --take / --ack-revert",
					ErrWIPDeferred, ErrWIPBlocked, shortSHA(head.LastAppliedSHA), owner, shortSHA(headSHA), o.Cfg.Git.Mainline)
			}
		}
	}
	// 4. Output-hash-aware upstream WIP check: defer downstream ONLY when upstream WIP has divergent/unverified outputs.
	// --take accepts that risk for a revertible stack, never for a migration:
	// it would run on a host generation that mainline is about to replace.
	if !opts.TakeWIP || st.Engine == "goose" {
		for _, dep := range st.DependsOn {
			if opts.TakeWIP && dep != st.Goose.ActivationStack {
				continue
			}
			depHead, _, derr := o.Store.GetHead(ctx, dep)
			if errors.Is(derr, ledger.ErrNotFound) {
				continue
			}
			if derr != nil {
				return false, fmt.Errorf("read upstream %s: %w", dep, derr)
			}
			if depHead.RecoveryDebt != "" {
				current(ctx).set("reason", "upstream_recovery")
				return false, fmt.Errorf("upstream %s has unresolved recovery debt", dep)
			}
			if depHead.Intent != nil {
				return false, fmt.Errorf("%w on upstream %s", execution.ErrInterrupted, dep)
			}
			depWIPActive := depHead.WIP != nil && !sameWorktree(depHead.WIP.Holder, actor)
			if depWIPActive {
				resolved, _ := o.WIPResolvedOnMainline(ctx, dep, depHead, mainlineSHA, headSHA)
				depWIPActive = !resolved
			}
			depUnmerged := false
			if !depWIPActive && depHead.LastAppliedSHA != "" && depHead.LastAppliedSHA != depHead.LastMainlineSHA {
				sameOwner := depHead.LastAppliedBy != nil && sameWorktree(*depHead.LastAppliedBy, actor)
				if !sameOwner {
					if ok, aerr := o.Repo.IsAncestor(ctx, depHead.LastAppliedSHA, headSHA); aerr != nil || !ok {
						depUnmerged = !o.equivalent(ctx, dep, depHead.AppliedDigest, mainlineSHA, headSHA)
					}
				}
			}
			if !depWIPActive && !depUnmerged {
				continue
			}
			if !depHead.OutputsDivergedFromMainline() {
				fmt.Fprintf(opts.Out, "stack %s: upstream %s has WIP, but outputs match mainline (%s) — proceeding\n",
					stackName, dep, shortSHA(depHead.LiveOutputsSHA256))
				continue
			}
			current(ctx).set("reason", "upstream_outputs")
			current(ctx).set("upstream", dep)
			if depWIPActive && depHead.WIP.IsExpired(now) {
				return false, fmt.Errorf("%w (%w): upstream %s has expired WIP with divergent/unverified outputs (live=%s mainline=%s); resolve %s first",
					ErrWIPExpired, ErrWIPBlocked, dep, shortSHA(depHead.LiveOutputsSHA256), shortSHA(depHead.MainlineOutputsSHA256), dep)
			}
			return false, fmt.Errorf("%w (%w): upstream %s has WIP with divergent/unverified outputs (live=%s mainline=%s); deferring %s until %s converges",
				ErrWIPDeferred, ErrWIPBlocked, dep, shortSHA(depHead.LiveOutputsSHA256), shortSHA(depHead.MainlineOutputsSHA256), stackName, dep)
		}
	}
	return wipAutoCleared, nil
}

func (o *Orchestrator) runLocal(
	ctx context.Context,
	stackName string,
	st config.StackConfig,
	runID string,
	actor ledger.Actor,
	headSHA, mainlineSHA string,
	failedPlanSHA string,
	dirty bool,
	dirtyFiles []string,
	isWIP bool,
	wipRef string,
	opts Options,
) (result error) {
	adp, err := engine.New(st.Engine)
	if err != nil {
		return err
	}

	// Acquire fenced S3 CAS lease for mutating modes (retrying up to WaitLease if another actor races us),
	// start heartbeat renewal so long applies never outlive lease TTL, and re-validate all guards under lease.
	var session *execution.Session
	var lease *ledger.Lease
	var leaseETag string
	var snap *gitx.SnapshotResult
	if opts.Mode != engine.ModePlan {
		leaseTTL := o.Cfg.Ledger.ParsedLeaseTTL()
		deadline := time.Now().Add(opts.WaitLease)
		for {
			endAcquire := phase(ctx, "lease_acquire")
			lease, leaseETag, err = o.Store.AcquireLease(ctx, stackName, runID, actor, leaseTTL)
			endAcquire(err)
			if err == nil {
				break
			}
			if !errors.Is(err, ledger.ErrLeaseHeld) || opts.WaitLease <= 0 || time.Now().After(deadline) {
				return err
			}
			fmt.Fprintf(opts.Out, "stack %s: %v; waiting to retry...\n", stackName, err)
			sleep := o.pollInterval()
			if rem := time.Until(deadline); rem < sleep {
				sleep = rem
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(sleep):
			}
		}
		guard := ledger.Keep(ctx, o.Store, lease, leaseETag, leaseTTL)
		defer func() { result = errors.Join(result, context.Cause(guard.Context), guard.Close()) }()
		ctx = guard.Context
		bucket := st.StateBucket
		if bucket == "" {
			bucket = o.Cfg.Ledger.Bucket
		}
		session = &execution.Session{Store: o.Store, Guard: guard, Proof: opts.proof, Dependencies: st.DependsOn, StateBucket: bucket, StateKey: st.StateKey,
			Record: ledger.RunRecord{RunID: runID, RepoID: o.Cfg.RepoID, Stack: stackName, Engine: st.Engine, Mode: string(opts.Mode), Runner: "local", Actor: actor, BaseSHA: headSHA, WIP: isWIP, StartedAt: time.Now().UTC()}}
		if err := session.Open(); err != nil {
			return err
		}
		// Re-read head under lease to eliminate check-then-lock TOCTOU races.
		freshHead, _, herr := o.Store.GetHead(ctx, stackName)
		if errors.Is(herr, ledger.ErrNotFound) {
			freshHead = &ledger.Head{Stack: stackName, Resources: map[string]ledger.ResourceProvenance{}}
		} else if herr != nil {
			return herr
		}
		failedPlanSHA = freshHead.FailedPlanSHA256
		session.Proof.WIPResolved, err = o.validateStackGuards(ctx, stackName, st, freshHead, headSHA, mainlineSHA, actor, opts)
		if err != nil {
			return err
		}
		if opts.Changed {
			needs, reason, nerr := o.stackNeedsRun(ctx, stackName, headSHA, dirty, dirtyFiles)
			if nerr != nil {
				return nerr
			}
			if !needs {
				current(ctx).set("outcome", "skipped")
				fmt.Fprintf(opts.Out, "stack %s: skipped after acquiring lease (%s)\n", stackName, reason)
				return nil
			}
		}
		if err := session.Admit(&st, o.Cfg.Stacks); err != nil {
			return err
		}
		// Publish immutable per-run WIP snapshot ONLY after holding the lease and passing guards.
		if isWIP && opts.Mode == engine.ModePatch {
			fmt.Fprintf(opts.Out, "⚠ wip: dirty/unmerged tree — snapshotting to %s\n", wipRef)
			snap, err = o.Repo.CreateWorktreeSnapshot(ctx, fmt.Sprintf("yuba wip %s (%s/%s)", stackName, actor.Host, actor.Worktree), o.Cfg.Git.WIP.Scan)
			if err != nil {
				return err
			}
			if err := o.Repo.PushWIPRef(ctx, o.Cfg.Git.Remote, wipRef, snap.CommitSHA); err != nil {
				return fmt.Errorf("push WIP snapshot %s: %w", wipRef, err)
			}
		}
	}

	if session != nil {
		rev := headSHA
		if snap != nil {
			rev = snap.CommitSHA
			now := time.Now().UTC()
			session.WIP = &ledger.WIPLease{Holder: actor, SnapshotRef: wipRef, SnapshotSHA: snap.CommitSHA, TreeID: snap.TreeID, BaseSHA: headSHA, Since: now, ExpiresAt: now.Add(o.Cfg.Git.WIP.ParsedTTL())}
		}
		session.Proof.InputDigest = o.digest(ctx, stackName, rev)
		if session.WIP != nil {
			session.WIP.InputDigest = session.Proof.InputDigest
			session.Record.TreeID = session.WIP.TreeID
		}
	}
	minTTL := st.ParsedMaxDuration(o.Cfg.Defaults.ParsedMaxDuration())
	endPlanCreds := phase(ctx, "plan_credentials")
	planCreds, err := creds.Resolve(ctx, o.Cfg, st.Credentials.Plan, creds.Request{
		Phase: "plan", Stack: stackName, Context: "local", RepoDir: o.Cfg.RepoRoot,
	}, minTTL, opts.IgnoreTTL)
	endPlanCreds(err)
	if err != nil {
		current(ctx).set("reason", "plan_credentials")
		return err
	}
	tmpRun, err := os.MkdirTemp("", "yuba-local-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmpRun)

	planEnv, cleanupPlanCreds, err := creds.Materialize(tmpRun, planCreds)
	if err != nil {
		return err
	}

	execDir := o.Cfg.RepoRoot
	startedAt := time.Now().UTC()

	var (
		art *engine.PlanArtifact
		sum *engine.PlanSummary
	)
	runPlanFn := func(dir string) error {
		endPlan := phase(ctx, "plan")
		var perr error
		art, sum, perr = adp.Plan(ctx, st, engine.PlanOptions{
			WorkDir: dir,
			Env:     planEnv,
			Fast:    opts.Fast,
			Targets: opts.Targets,
			Mode:    opts.Mode,
			Out:     opts.Out,
		})
		endPlan(perr)
		return perr
	}

	if opts.Mode == engine.ModeReconcile && mainlineSHA != "" {
		err = o.Repo.WithDetachedWorktree(ctx, mainlineSHA, runPlanFn)
	} else {
		err = runPlanFn(execDir)
	}
	if err != nil {
		cleanupPlanCreds()
		return err
	}

	if art.Cleanup != nil {
		defer art.Cleanup()
	}
	// Evaluate Formae-style Plan-JSON gate.
	viols := engine.EvaluateGate(sum, engine.GatePolicy{
		Mode:         opts.Mode,
		Remote:       false,
		AllowAddrs:   toSet(opts.AllowAddrs),
		AllowReplace: toSet(st.Gate.AllowReplace),
		ProtectGlobs: st.Gate.Protect,
	})
	current(ctx).plan(sum, len(viols))
	if art != nil {
		current(ctx).set("targeted", art.Targeted)
	}
	printSummary(opts.Out, sum, viols)
	if opts.OnPlan != nil {
		opts.OnPlan(stackName, sum)
	}
	if len(viols) > 0 {
		current(ctx).set("reason", "plan_gate")
		cleanupPlanCreds()
		return fmt.Errorf("blocked by %s gate (%d violation(s))", opts.Mode, len(viols))
	}
	if opts.Mode == engine.ModePlan {
		cleanupPlanCreds()
		return nil
	}
	if opts.Changed && engine.PausesOnFailure(st.Engine) && failedPlanSHA != "" && art.SHA256 == failedPlanSHA {
		cleanupPlanCreds()
		current(ctx).set("outcome", "skipped")
		fmt.Fprintf(opts.Out, "⚠ stack %s: skipped — plan %s matches previous failed apply; change config or run `yuba apply %s` explicitly\n", stackName, shortSHA(failedPlanSHA), stackName)
		return nil
	}
	if err := o.migrationHeld(ctx, st, sum, headSHA, actor); err != nil {
		cleanupPlanCreds()
		return err
	}
	session.Planned(art, sum)
	if session.SkipApply() {
		// Record verified no-op convergence in the ledger so --changed stops re-planning this stack.
		var liveOutHash string
		if hasher, ok := adp.(engine.OutputsHasher); ok {
			if h, herr := hasher.HashOutputs(ctx, st, execDir, planEnv); herr == nil {
				liveOutHash = h
			}
		}
		cleanupPlanCreds()

		if err := o.checkCheckout(ctx, headSHA, snap); err != nil {
			return err
		}
		if err := session.Finish(&engine.ApplyResult{OutputsSHA256: liveOutHash}, nil, true); err != nil {
			return err
		}
		fmt.Fprintf(opts.Out, "✓ no changes to apply at %s\n", shortSHA(headSHA))
		return nil
	}
	cleanupPlanCreds() // drop PLAN credentials immediately before prompting!

	// Interactive approval (unless profile/flag sets auto).
	if !opts.AutoApprove && o.Cfg.Defaults.Approval != "auto" {
		if !confirm(opts.In, opts.Out, fmt.Sprintf("Mint apply credentials and apply (%s)? [y/N]: ", opts.Mode)) {
			current(ctx).set("outcome", "declined")
			opts.declined[stackName] = true
			fmt.Fprintln(opts.Out, "aborted.")
			return nil
		}
	}

	// Mint APPLY credentials ONLY after human approval!
	endApplyCreds := phase(ctx, "apply_credentials")
	applyCreds, err := creds.Resolve(ctx, o.Cfg, st.Credentials.Apply, creds.Request{
		Phase: "apply", Stack: stackName, Context: "local", RepoDir: o.Cfg.RepoRoot,
	}, minTTL, opts.IgnoreTTL)
	endApplyCreds(err)
	if err != nil {
		current(ctx).set("reason", "apply_credentials")
		return err
	}
	applyEnv, cleanupApplyCreds, err := creds.Materialize(tmpRun, applyCreds)
	if err != nil {
		return err
	}
	defer cleanupApplyCreds()

	if err := o.checkCheckout(ctx, headSHA, snap); err != nil {
		return err
	}
	if err := session.Begin(actor); err != nil {
		return err
	}
	endApply := phase(ctx, "apply")
	applyRes, applyErr := session.Apply(adp, st, art, engine.ApplyOptions{
		WorkDir: execDir,
		Env:     applyEnv,
		Out:     opts.Out,
	}, nil)
	endApply(applyErr)
	if applyRes != nil {
		current(ctx).set("applied_count", len(applyRes.AppliedAddrs))
		current(ctx).set("failed_count", len(applyRes.FailedAddrs))
	}
	if applyErr != nil {
		if session.Record.Outcome != "" {
			current(ctx).set("outcome", session.Record.Outcome)
		}
		return applyErr
	}
	current(ctx).set("outcome", session.Record.Outcome)
	finishedAt := session.Record.FinishedAt

	fmt.Fprintf(opts.Out, "✓ %s complete (%s) · run %s · sha %s\n", opts.Mode, finishedAt.Sub(startedAt).Round(100*time.Millisecond), runID, shortSHA(headSHA))
	return nil
}

func (o *Orchestrator) runRemote(
	ctx context.Context,
	stackName string,
	st config.StackConfig,
	rc config.Runner,
	runID string,
	actor ledger.Actor,
	headSHA string,
	failedPlanSHA string,
	snap *gitx.SnapshotResult,
	isWIP bool,
	wipRef string,
	opts Options,
) error {
	archiveSHA := headSHA
	var treeID, snapSHA string
	if snap != nil {
		archiveSHA = snap.CommitSHA
		treeID = snap.TreeID
		snapSHA = snap.CommitSHA
	}
	bundleTar, err := o.Repo.ArchiveCommit(ctx, archiveSHA)
	if err != nil {
		return err
	}
	minTTL := st.ParsedMaxDuration(o.Cfg.Defaults.ParsedMaxDuration())
	endPlanCreds := phase(ctx, "plan_credentials")
	planCreds, err := creds.Resolve(ctx, o.Cfg, st.Credentials.Plan, creds.Request{
		Phase: "plan", Stack: stackName, Context: "remote", RepoDir: o.Cfg.RepoRoot,
	}, minTTL, opts.IgnoreTTL)
	endPlanCreds(err)
	if err != nil {
		return err
	}

	client := &runner.SSHClient{Target: rc}
	endSubmit := phase(ctx, "remote_submit")
	_, err = client.Submit(ctx, runner.SubmitMsg{
		Proof:          opts.proof,
		RunID:          runID,
		RepoID:         o.Cfg.RepoID,
		Stack:          stackName,
		Mode:           opts.Mode,
		Fast:           opts.Fast,
		Targets:        opts.Targets,
		BaseSHA:        headSHA,
		TreeID:         treeID,
		WIP:            isWIP,
		WIPRef:         wipRef,
		WIPSnapshotSHA: snapSHA,
		Actor:          actor,
		PlanCreds:      planCreds,
		BundleTar:      bundleTar,
		ApprovalTTL:    o.Cfg.Defaults.ParsedApprovalTTL(),
		AllowAddrs:     opts.AllowAddrs,
		Ledger:         &o.Cfg.Ledger,
		BackendConfig:  st.BackendConfig,
	})
	endSubmit(err)
	if err != nil {
		return err
	}

	var gotSummary *runner.SummaryMsg
	endPlan := phase(ctx, "remote_plan")
	stMsg, err := client.Tail(ctx, runID, 0, opts.Out, func(sm runner.SummaryMsg) {
		gotSummary = &sm
		current(ctx).plan(sm.Summary, len(sm.Violations))
		printSummary(opts.Out, sm.Summary, sm.Violations)
		if opts.OnPlan != nil {
			opts.OnPlan(stackName, sm.Summary)
		}
	})
	if err == nil && stMsg.State.IsTerminal() && stMsg.State != runner.StateSucceeded {
		endPlan(errors.New("remote plan failed"))
	} else {
		endPlan(err)
	}
	if err != nil {
		return err
	}
	if stMsg.State.IsTerminal() {
		if stMsg.State != runner.StateSucceeded {
			if stMsg.Reason != "" {
				current(ctx).set("reason", stMsg.Reason)
			}
			return fmt.Errorf("remote run %s ended in state %s: %s", runID, stMsg.State, stMsg.Error)
		}
		return nil
	}
	if opts.Mode == engine.ModePlan {
		return nil
	}
	if gotSummary == nil || len(gotSummary.Violations) > 0 {
		return errors.New("remote plan blocked by gate")
	}
	if opts.Changed && engine.PausesOnFailure(st.Engine) && failedPlanSHA != "" && gotSummary.Summary.PlanSHA256 == failedPlanSHA {
		_, cancelErr := client.Cancel(ctx, runID, "graceful")
		current(ctx).set("outcome", "skipped")
		fmt.Fprintf(opts.Out, "⚠ stack %s: skipped — plan %s matches previous failed apply; change config or run `yuba apply %s` explicitly\n", stackName, shortSHA(failedPlanSHA), stackName)
		return cancelErr
	}
	if err := o.migrationHeld(ctx, st, gotSummary.Summary, headSHA, actor); err != nil {
		_, cancelErr := client.Cancel(ctx, runID, "graceful")
		return errors.Join(err, cancelErr)
	}

	if !opts.AutoApprove && o.Cfg.Defaults.Approval != "auto" {
		if !confirm(opts.In, opts.Out, "Mint apply credentials and approve remote run? [y/N]: ") {
			current(ctx).set("outcome", "declined")
			opts.declined[stackName] = true
			_, _ = client.Cancel(ctx, runID, "graceful")
			return nil
		}
	}

	endApplyCreds := phase(ctx, "apply_credentials")
	applyCreds, err := creds.Resolve(ctx, o.Cfg, st.Credentials.Apply, creds.Request{
		Phase: "apply", Stack: stackName, Context: "remote", RepoDir: o.Cfg.RepoRoot,
	}, minTTL, opts.IgnoreTTL)
	endApplyCreds(err)
	if err != nil {
		current(ctx).set("reason", "apply_credentials")
		_, cancelErr := client.Cancel(ctx, runID, "graceful")
		return errors.Join(err, cancelErr)
	}
	if _, err := client.Approve(ctx, runner.ApproveMsg{
		RunID:      runID,
		PlanSHA256: gotSummary.Summary.PlanSHA256,
		Actor:      actor,
		ApplyCreds: applyCreds,
	}); err != nil {
		current(ctx).set("outcome", "unknown")
		current(ctx).set("reason", "approval_transport")
		return err
	}
	fmt.Fprintf(opts.Out, "✓ approved remote run %s (keep connected for client hooks)\n", runID)
	endApply := phase(ctx, "remote_apply")
	finalSt, err := client.Tail(ctx, runID, stMsg.LogOffset, opts.Out, nil)
	lastHook := -1
	for err == nil && finalSt.State == runner.StateVerifying {
		i := finalSt.HookIndex
		// Run only a known, local client command, never an argv from a remote peer.
		if finalSt.RunID != runID || finalSt.Stack != stackName || finalSt.PlanSHA256 != gotSummary.Summary.PlanSHA256 ||
			i < 0 || i <= lastHook || i >= len(st.Hooks.PostApply) || st.Hooks.PostApply[i].On != "client" {
			err = errors.New("unexpected remote request for post_apply verification")
			break
		}
		lastHook = i
		hookErr := o.checkCheckout(ctx, headSHA, snap)
		if hookErr == nil {
			hookErr = execution.RunHook(ctx, st.Hooks.PostApply[i], o.Cfg.RepoRoot, opts.Out)
		}
		if _, err = client.Verify(ctx, runner.VerifyMsg{RunID: runID, PlanSHA256: finalSt.PlanSHA256, Index: i, Passed: hookErr == nil}); err != nil {
			break
		}
		finalSt, err = client.Tail(ctx, runID, finalSt.LogOffset, opts.Out, nil)
	}
	if err == nil && finalSt.State != runner.StateSucceeded {
		endApply(errors.New("remote apply failed"))
	} else {
		endApply(err)
	}
	if err != nil {
		current(ctx).set("outcome", "unknown")
		current(ctx).set("reason", "runner_disconnected")
		return err
	}
	if finalSt.State != runner.StateSucceeded {
		if finalSt.Reason != "" {
			current(ctx).set("reason", finalSt.Reason)
		}
		if finalSt.Partial {
			current(ctx).set("outcome", "partial")
		}
		return fmt.Errorf("remote run %s ended in state %s: %s", runID, finalSt.State, finalSt.Error)
	}
	current(ctx).set("outcome", "applied")
	return nil
}

func printSummary(w io.Writer, sum *engine.PlanSummary, viols []engine.GateViolation) {
	if sum == nil {
		return
	}
	preview := ""
	if sum.PreviewOnly {
		preview = " [preview only]"
	}
	fmt.Fprintf(w, "\nPlan%s (sha256:%s): +%d ~%d -%d ±%d\n",
		preview, shortSHA(sum.PlanSHA256), sum.Add, sum.Change, sum.Destroy, sum.Replace)
	for _, c := range sum.Changes {
		fmt.Fprintf(w, "  %-14s %s\n", strings.Join(c.Actions, "/"), c.Address)
		if c.Type == "vyos_config" {
			for _, path := range c.Attributes {
				fmt.Fprintf(w, "    %s\n", path)
			}
		}
	}
	if sum.Unknown > 0 {
		fmt.Fprintf(w, "  ⚠ %d target(s) could not be read: their state is unknown\n", sum.Unknown)
	}
	for _, h := range sum.Hosts {
		printHost(w, h)
	}
	for _, v := range viols {
		fmt.Fprintf(w, "  ✗ GATE BLOCKED %s: %s\n", v.Address, v.Reason)
	}
}

func printHost(w io.Writer, h engine.HostPlan) {
	fmt.Fprintf(w, "\nnixos.%s (%s): %s\n", h.Name, h.Address, strings.ToUpper(string(h.Status)))
	fmt.Fprintf(w, "  candidate:    %s\n", h.Candidate)
	if h.Status == engine.HostUnknown {
		fmt.Fprintf(w, "  %s\n", strings.ReplaceAll(h.Reason, "\n", "\n  "))
		return
	}
	fmt.Fprintf(w, "  running:      %s\n", h.Running)
	fmt.Fprintf(w, "  profile:      %s\n", h.Profile)
	fmt.Fprintf(w, "  boot default: %s\n", h.Boot)
	if h.Boot != h.Profile {
		fmt.Fprintln(w, "  ⚠ the boot loader does not select the system profile: an apply will refuse this host")
	}
	if h.Running != h.Boot {
		fmt.Fprintln(w, "  ⚠ the host already differs from its own boot default: a reboot would change it")
	}
	if h.Diff == nil {
		return
	}
	printNames(w, "packages", h.Diff.Packages)
	printNames(w, "unit files", h.Diff.Units)
	printNames(w, "other files", h.Diff.Files)
	fmt.Fprintln(w, "  not shown: which units would restart. That needs the closure copied to the host for a dry activation.")
}

func printNames(w io.Writer, kind string, d engine.NameDiff) {
	fmt.Fprintf(w, "  %s: %d added, %d removed, %d changed", kind, len(d.Added), len(d.Removed), len(d.Changed))
	if len(d.Rebuilt) > 0 {
		fmt.Fprintf(w, ", %d rebuilt at the same version", len(d.Rebuilt))
	}
	fmt.Fprintln(w)
	const limit = 40
	for _, g := range []struct {
		sign  string
		names []string
	}{{"+", d.Added}, {"-", d.Removed}, {"~", d.Changed}} {
		for i, n := range g.names {
			if i == limit {
				fmt.Fprintf(w, "    %s ... %d more (all are in --json)\n", g.sign, len(g.names)-limit)
				break
			}
			fmt.Fprintf(w, "    %s %s\n", g.sign, n)
		}
	}
}

func confirm(in io.Reader, out io.Writer, prompt string) bool {
	if in == nil {
		in = os.Stdin
	}
	fmt.Fprint(out, prompt)
	line, _ := bufio.NewReader(in).ReadString('\n')
	ans := strings.ToLower(strings.TrimSpace(line))
	return ans == "y" || ans == "yes"
}

func shortSHA(s string) string {
	if len(s) > 8 {
		return s[:8]
	}
	return s
}

func sameWorktree(a, b ledger.Actor) bool {
	return a.Host == b.Host && a.Worktree == b.Worktree
}

func toSet(items []string) map[string]bool {
	m := make(map[string]bool, len(items))
	for _, it := range items {
		m[it] = true
	}
	return m
}

// A local run reads the working directory. Refuse to attribute a plan to a
// stale Git snapshot if another process changed it while approval was pending.
func (o *Orchestrator) checkCheckout(ctx context.Context, head string, snap *gitx.SnapshotResult) error {
	rev, err := o.Repo.HeadSHA(ctx)
	if err != nil {
		return err
	}
	if rev != head {
		return execution.ErrChanged
	}
	if snap == nil {
		dirty, err := o.Repo.IsDirty(ctx)
		if err != nil {
			return err
		}
		if dirty {
			return fmt.Errorf("checkout changed while planning: %w", execution.ErrChanged)
		}
		return nil
	}
	tree, err := o.Repo.WorktreeTree(ctx, head)
	if err != nil {
		return err
	}
	if tree != snap.TreeID {
		return fmt.Errorf("WIP changed while planning: %w", execution.ErrChanged)
	}
	return nil
}
