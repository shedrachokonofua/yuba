package orchestrator

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/creds"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/gitx"
	"github.com/shedrachokonofua/yuba/internal/ledger"
	"github.com/shedrachokonofua/yuba/internal/runner"
)

// ErrWIPBlocked indicates a stack cannot be applied because another worktree holds
// an active WIP lease or has an unmerged branch apply live in state.
var ErrWIPBlocked = errors.New("blocked by active WIP")

type Options struct {
	Mode        engine.Mode
	Fast        bool
	Targets     []string
	ForceLocal  bool
	ForceRemote bool
	Changed     bool
	SkipLocal   bool
	SkipWIP     bool
	WaitLease   time.Duration
	AllowAddrs  []string
	AckRevert   []string
	TakeWIP     bool
	IgnoreTTL   bool
	AutoApprove bool
	Out         io.Writer
	In          io.Reader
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
	var b [4]byte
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
func (o *Orchestrator) RunStacks(ctx context.Context, stackArgs []string, opts Options) error {
	if opts.Out == nil {
		opts.Out = os.Stdout
	}
	cwd, _ := os.Getwd()
	var targets []string
	var err error
	if opts.Changed {
		targets, err = o.SelectChangedStacks(ctx, stackArgs, opts.SkipLocal, opts.Out)
	} else if len(stackArgs) > 0 {
		targets, err = o.Cfg.ResolveOrder(stackArgs)
	} else {
		changed, _ := o.Repo.ChangedFiles(ctx, o.Cfg.Git.Remote+"/"+o.Cfg.Git.Mainline)
		targets, err = o.Cfg.DetectStacks(cwd, changed)
	}
	if err != nil {
		return err
	}
	if opts.SkipLocal && !opts.Changed {
		filtered := targets[:0]
		for _, name := range targets {
			if o.Cfg.Stacks[name].Run == "local" {
				fmt.Fprintf(opts.Out, "stack %s: skipped (run: local, --skip-local)\n", name)
				continue
			}
			filtered = append(filtered, name)
		}
		targets = filtered
	}
	if len(targets) == 0 {
		fmt.Fprintln(opts.Out, "yuba: all stacks up to date — nothing to do")
		return nil
	}
	var skippedWIP []string
	for _, stName := range targets {
		if err := o.runOneStack(ctx, stName, opts); err != nil {
			if opts.SkipWIP && errors.Is(err, ErrWIPBlocked) {
				fmt.Fprintf(opts.Out, "⚠ stack %s: skipped (--skip-wip): %v\n", stName, err)
				skippedWIP = append(skippedWIP, stName)
				continue
			}
			return fmt.Errorf("stack %s: %w", stName, err)
		}
	}
	if len(skippedWIP) > 0 {
		fmt.Fprintf(opts.Out, "⚠ yuba: skipped %d WIP-held stack(s): %s\n", len(skippedWIP), strings.Join(skippedWIP, ", "))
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
		dirtyFiles, _ = o.Repo.ChangedFiles(ctx, headSHA)
	}

	var selected []string
	for _, name := range ordered {
		st := o.Cfg.Stacks[name]
		if skipLocal && st.Run == "local" {
			fmt.Fprintf(out, "stack %s: skipped (run: local, --skip-local)\n", name)
			continue
		}
		needs, reason, err := o.stackNeedsRun(ctx, name, headSHA, dirty, dirtyFiles)
		if err != nil {
			return nil, err
		}
		if needs {
			fmt.Fprintf(out, "stack %s: selected (%s)\n", name, reason)
			selected = append(selected, name)
		} else {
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
	if head.WIP != nil {
		return true, "active WIP lease", nil
	}
	if head.Targeted {
		return true, "previous targeted run", nil
	}
	baseSHA := head.LastAppliedSHA
	if baseSHA == "" {
		baseSHA = head.LastMainlineSHA
	}
	if baseSHA == "" {
		return true, "no applied SHA in ledger", nil
	}
	if baseSHA == headSHA {
		if dirty && o.Cfg.StackMatchesAny(name, dirtyFiles) {
			return true, fmt.Sprintf("uncommitted changes at %s", shortSHA(headSHA)), nil
		}
		return false, fmt.Sprintf("already applied at %s", shortSHA(headSHA)), nil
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

func (o *Orchestrator) runOneStack(ctx context.Context, stackName string, opts Options) error {
	st := o.Cfg.Stacks[stackName]
	actor := CurrentActor(o.Repo)

	// Advisory agent policy: agents plan, humans approve.
	if actor.Kind == "agent" && opts.Mode != engine.ModePlan {
		return errors.New("YUBA_ACTOR_KIND=agent is restricted to plan-only (agents plan, humans approve)")
	}

	runnerName, runnerCfg, err := o.Cfg.EffectiveRunner(stackName, opts.ForceLocal, opts.ForceRemote)
	if err != nil {
		return err
	}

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
		waited, werr := o.waitForLeaseClear(ctx, stackName, opts.WaitLease, opts.Out)
		if werr != nil {
			return werr
		}
		if opts.Changed {
			var dirtyFiles []string
			if dirty {
				dirtyFiles, _ = o.Repo.ChangedFiles(ctx, headSHA)
			}
			needs, reason, nerr := o.stackNeedsRun(ctx, stackName, headSHA, dirty, dirtyFiles)
			if nerr != nil {
				return nerr
			}
			if !needs {
				if waited {
					fmt.Fprintf(opts.Out, "stack %s: skipped after waiting for lease (%s)\n", stackName, reason)
				} else {
					fmt.Fprintf(opts.Out, "stack %s: skipped (%s)\n", stackName, reason)
				}
				return nil
			}
		}
	}

	// Read ledger head & enforce ancestry + WIP + out-of-band fingerprint guards.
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
			fmt.Fprintf(opts.Out, "⚠ out-of-band drift: state moved outside yuba (%s -> %s); run `yuba ledger repair %s` after reviewing\n",
				head.StateFingerprint, liveFP, stackName)
		}
	}

	// Auto-clear WIP if mainline tree now matches the WIP snapshot tree, or if a clean
	// feature-branch apply (TreeID == tree(BaseSHA)) has now been merged into mainline.
	wipAutoCleared := false
	if head.WIP != nil && mainlineSHA != "" {
		if mTree, terr := o.Repo.TreeID(ctx, mainlineSHA); terr == nil && mTree == head.WIP.TreeID {
			head.WIP = nil
			wipAutoCleared = true
		} else if head.WIP.BaseSHA != "" {
			if ok, aerr := o.Repo.IsAncestor(ctx, head.WIP.BaseSHA, mainlineSHA); aerr == nil && ok {
				if bTree, berr := o.Repo.TreeID(ctx, head.WIP.BaseSHA); berr == nil && bTree == head.WIP.TreeID {
					head.WIP = nil
					wipAutoCleared = true
				}
			}
		}
	}

	ackSet := toSet(opts.AckRevert)
	if opts.Mode != engine.ModePlan {
		// 1. Ancestry check against last_mainline_sha.
		if head.LastMainlineSHA != "" && len(ackSet) == 0 {
			ok, aerr := o.Repo.IsAncestor(ctx, head.LastMainlineSHA, headSHA)
			if aerr != nil || !ok {
				return fmt.Errorf("blocked: HEAD (%s) does not contain last mainline commit %s.\n  Run `git pull --rebase` (or pass --ack-revert=<addr> to intentionally roll back)",
					shortSHA(headSHA), shortSHA(head.LastMainlineSHA))
			}
		}
		// 2. WIP lease collision check.
		if head.WIP != nil && !sameWorktree(head.WIP.Holder, actor) && !opts.TakeWIP {
			if actor.Kind == "ci" {
				return fmt.Errorf("%w: active WIP lease held by %s/%s (age %s); exiting without overwriting local work",
					ErrWIPBlocked, head.WIP.Holder.Host, head.WIP.Holder.Worktree, time.Since(head.WIP.Since).Round(time.Second))
			}
			return fmt.Errorf("%w: active WIP lease held by %s/%s (since %s, ref %s).\n  Run `yuba resume %s`, `yuba wip drop %s`, or `--take`",
				ErrWIPBlocked, head.WIP.Holder.Host, head.WIP.Holder.Worktree, head.WIP.Since.Format(time.RFC3339), head.WIP.SnapshotRef, stackName, stackName)
		}
		// 3. Unmerged feature-branch apply check (guards LastAppliedSHA != LastMainlineSHA even without a WIP lease).
		if head.LastAppliedSHA != "" && head.LastAppliedSHA != head.LastMainlineSHA && !opts.TakeWIP && len(ackSet) == 0 {
			sameOwner := head.LastAppliedBy != nil && sameWorktree(*head.LastAppliedBy, actor)
			if !sameOwner {
				ok, aerr := o.Repo.IsAncestor(ctx, head.LastAppliedSHA, headSHA)
				if aerr != nil || !ok {
					owner := "another worktree"
					if head.LastAppliedBy != nil {
						owner = fmt.Sprintf("%s/%s", head.LastAppliedBy.Host, head.LastAppliedBy.Worktree)
					}
					return fmt.Errorf("%w: live state is at unmerged commit %s (applied by %s), which is not in HEAD (%s); merge it to %s or pass --take / --ack-revert",
						ErrWIPBlocked, shortSHA(head.LastAppliedSHA), owner, shortSHA(headSHA), o.Cfg.Git.Mainline)
				}
			}
		}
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

	var snap *gitx.SnapshotResult
	wipRef := o.Cfg.Git.WIP.RefPrefix + stackName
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

	runID := NewRunID()
	fmt.Fprintf(opts.Out, "stack: %s  engine: %s  mode: %s  runner: %s  run: %s\n", stackName, st.Engine, opts.Mode, runnerName, runID)

	// Remote execution path (v2 SSH + systemd template unit).
	if runnerCfg != nil {
		return o.runRemote(ctx, stackName, st, *runnerCfg, runID, actor, headSHA, snap, isWIP, wipRef, opts)
	}

	// Local execution path.
	return o.runLocal(ctx, stackName, st, runID, actor, headSHA, mainlineSHA, snap, isWIP, wipAutoCleared, inputPins, opts)
}

func (o *Orchestrator) runLocal(
	ctx context.Context,
	stackName string,
	st config.StackConfig,
	runID string,
	actor ledger.Actor,
	headSHA, mainlineSHA string,
	snap *gitx.SnapshotResult,
	isWIP bool,
	wipAutoCleared bool,
	inputPins []ledger.InputPin,
	opts Options,
) error {
	adp, err := engine.New(st.Engine)
	if err != nil {
		return err
	}

	// Acquire fenced S3 CAS lease for mutating modes (retrying up to WaitLease if another actor races us).
	var lease *ledger.Lease
	var leaseETag string
	if opts.Mode != engine.ModePlan {
		deadline := time.Now().Add(opts.WaitLease)
		for {
			lease, leaseETag, err = o.Store.AcquireLease(ctx, stackName, runID, actor, o.Cfg.Ledger.ParsedLeaseTTL())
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
		defer func() { _ = o.Store.ReleaseLease(context.Background(), stackName, lease.Fence) }()
		_ = leaseETag
		if opts.Changed {
			needs, reason, nerr := o.stackNeedsRun(ctx, stackName, headSHA, false, nil)
			if nerr == nil && !needs {
				fmt.Fprintf(opts.Out, "stack %s: skipped after acquiring lease (%s)\n", stackName, reason)
				return nil
			}
		}
	}

	minTTL := st.ParsedMaxDuration(o.Cfg.Defaults.ParsedMaxDuration())
	planCreds, err := creds.Resolve(ctx, o.Cfg, st.Credentials.Plan, creds.Request{
		Phase: "plan", Stack: stackName, Context: "local", RepoDir: o.Cfg.RepoRoot,
	}, minTTL, opts.IgnoreTTL)
	if err != nil {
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
		var perr error
		art, sum, perr = adp.Plan(ctx, st, engine.PlanOptions{
			WorkDir: dir,
			Env:     planEnv,
			Fast:    opts.Fast,
			Targets: opts.Targets,
			Mode:    opts.Mode,
			Out:     opts.Out,
		})
		return perr
	}

	if opts.Mode == engine.ModeReconcile && mainlineSHA != "" {
		err = o.Repo.WithDetachedWorktree(ctx, mainlineSHA, runPlanFn)
	} else {
		err = runPlanFn(execDir)
	}
	cleanupPlanCreds() // drop PLAN credentials immediately before prompting!
	if err != nil {
		return err
	}

	// Evaluate Formae-style Plan-JSON gate.
	viols := engine.EvaluateGate(sum, engine.GatePolicy{
		Mode:         opts.Mode,
		Remote:       false,
		AllowAddrs:   toSet(opts.AllowAddrs),
		AllowReplace: toSet(st.Gate.AllowReplace),
		ProtectGlobs: st.Gate.Protect,
	})
	printSummary(opts.Out, sum, viols)
	if len(viols) > 0 {
		return fmt.Errorf("blocked by %s gate (%d violation(s))", opts.Mode, len(viols))
	}
	if opts.Mode == engine.ModePlan {
		return nil
	}
	if len(sum.Changes) == 0 {
		fmt.Fprintln(opts.Out, "✓ no changes to apply")
		return nil
	}

	// Interactive approval (unless profile/flag sets auto).
	if !opts.AutoApprove && o.Cfg.Defaults.Approval != "auto" {
		if !confirm(opts.In, opts.Out, fmt.Sprintf("Mint apply credentials and apply (%s)? [y/N]: ", opts.Mode)) {
			fmt.Fprintln(opts.Out, "aborted.")
			return nil
		}
	}

	// Mint APPLY credentials ONLY after human approval!
	applyCreds, err := creds.Resolve(ctx, o.Cfg, st.Credentials.Apply, creds.Request{
		Phase: "apply", Stack: stackName, Context: "local", RepoDir: o.Cfg.RepoRoot,
	}, minTTL, opts.IgnoreTTL)
	if err != nil {
		return err
	}
	applyEnv, cleanupApplyCreds, err := creds.Materialize(tmpRun, applyCreds)
	if err != nil {
		return err
	}
	defer cleanupApplyCreds()

	// Write pre-apply intent record (crash safety).
	plannedAddrs := make([]string, 0, len(sum.Changes))
	for _, c := range sum.Changes {
		plannedAddrs = append(plannedAddrs, c.Address)
	}
	if _, _, err := ledger.WriteHeadFenced(ctx, o.Store, stackName, lease.Fence, func(h *ledger.Head) error {
		h.Engine = st.Engine
		h.Intent = &ledger.Intent{
			RunID:     runID,
			Fence:     lease.Fence,
			Actor:     actor,
			Mode:      string(opts.Mode),
			Planned:   plannedAddrs,
			StartedAt: time.Now().UTC(),
		}
		return nil
	}); err != nil {
		return fmt.Errorf("write pre-apply intent: %w", err)
	}

	applyRes, applyErr := adp.Apply(ctx, st, art, engine.ApplyOptions{
		WorkDir: execDir,
		Env:     applyEnv,
		Out:     opts.Out,
	})

	finishedAt := time.Now().UTC()
	status := "SUCCEEDED"
	errStr := ""
	if applyErr != nil {
		status = "FAILED"
		errStr = applyErr.Error()
	}

	var newStateFP string
	if st.StateKey != "" {
		sb := st.StateBucket
		if sb == "" {
			sb = o.Cfg.Ledger.Bucket
		}
		if fp, ferr := o.Store.HeadObjectFingerprint(ctx, sb, st.StateKey); ferr == nil {
			newStateFP = fp
		}
	}

	rec := &ledger.RunRecord{
		RunID:            runID,
		RepoID:           o.Cfg.RepoID,
		Stack:            stackName,
		Engine:           st.Engine,
		EngineVersion:    art.EngineVersion,
		Mode:             string(opts.Mode),
		Runner:           "local",
		Actor:            actor,
		ApprovedBy:       &actor,
		Fence:            lease.Fence,
		BaseSHA:          headSHA,
		WIP:              isWIP,
		Targeted:         art.Targeted,
		PlanSHA256:       art.SHA256,
		Changes:          sum.Changes,
		Inputs:           inputPins,
		Status:           status,
		Error:            errStr,
		StartedAt:        startedAt,
		FinishedAt:       finishedAt,
		StateFingerprint: newStateFP,
	}
	if snap != nil {
		rec.TreeID = snap.TreeID
	}
	if applyRes != nil {
		rec.AppliedAddrs = applyRes.AppliedAddrs
		rec.FailedAddrs = applyRes.FailedAddrs
	}
	_ = o.Store.PutRunRecord(ctx, stackName, rec)

	// Finalize head ledger even on partial failure so mutated resources get provenance!
	_, _, _ = ledger.WriteHeadFenced(ctx, o.Store, stackName, lease.Fence, func(h *ledger.Head) error {
		h.Intent = nil
		h.Engine = st.Engine
		if art.EngineVersion != "" {
			h.EngineVersion = art.EngineVersion
		}
		h.LastRunID = runID
		h.LastAppliedSHA = headSHA
		h.LastAppliedBy = &actor
		h.LastAppliedAt = &finishedAt
		if newStateFP != "" {
			h.StateFingerprint = newStateFP
		}
		h.Inputs = inputPins
		if art.Targeted {
			h.Targeted = true
		} else if opts.Mode == engine.ModeReconcile && applyErr == nil {
			h.Targeted = false
		}
		if !isWIP && applyErr == nil {
			h.LastMainlineSHA = headSHA
			if h.WIP != nil && (wipAutoCleared || sameWorktree(h.WIP.Holder, actor) || opts.Mode == engine.ModeReconcile) {
				h.WIP = nil
			}
		} else if isWIP && snap != nil {
			h.WIP = &ledger.WIPLease{
				Holder:      actor,
				SnapshotRef: o.Cfg.Git.WIP.RefPrefix + stackName,
				SnapshotSHA: snap.CommitSHA,
				TreeID:      snap.TreeID,
				BaseSHA:     headSHA,
				Touched:     rec.AppliedAddrs,
				Since:       finishedAt,
				ExpiresAt:   finishedAt.Add(o.Cfg.Git.WIP.ParsedTTL()),
			}
		}
		for _, addr := range rec.AppliedAddrs {
			h.Resources[addr] = ledger.ResourceProvenance{
				LastSHA:   headSHA,
				RunID:     runID,
				Action:    string(opts.Mode),
				Actor:     actor,
				AppliedAt: finishedAt,
			}
		}
		return nil
	})

	if applyErr != nil {
		return applyErr
	}

	// Execute client-side post_apply hooks.
	for _, hook := range st.Hooks.PostApply {
		if hook.On != "client" {
			continue
		}
		hcmd := exec.CommandContext(ctx, hook.Run[0], hook.Run[1:]...)
		hcmd.Dir = o.Cfg.RepoRoot
		hcmd.Stdout = opts.Out
		hcmd.Stderr = opts.Out
		if herr := hcmd.Run(); herr != nil {
			return fmt.Errorf("post_apply client hook %v: %w", hook.Run, herr)
		}
	}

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
	planCreds, err := creds.Resolve(ctx, o.Cfg, st.Credentials.Plan, creds.Request{
		Phase: "plan", Stack: stackName, Context: "remote", RepoDir: o.Cfg.RepoRoot,
	}, minTTL, opts.IgnoreTTL)
	if err != nil {
		return err
	}

	client := &runner.SSHClient{Target: rc}
	_, err = client.Submit(ctx, runner.SubmitMsg{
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
	if err != nil {
		return err
	}

	var gotSummary *runner.SummaryMsg
	stMsg, err := client.Tail(ctx, runID, 0, opts.Out, func(sm runner.SummaryMsg) {
		gotSummary = &sm
		printSummary(opts.Out, sm.Summary, sm.Violations)
	})
	if err != nil {
		return err
	}
	if opts.Mode == engine.ModePlan || stMsg.State.IsTerminal() {
		return nil
	}
	if gotSummary == nil || len(gotSummary.Violations) > 0 {
		return errors.New("remote plan blocked by gate")
	}

	if !opts.AutoApprove && o.Cfg.Defaults.Approval != "auto" {
		if !confirm(opts.In, opts.Out, "Mint apply credentials and approve remote run? [y/N]: ") {
			_, _ = client.Cancel(ctx, runID, "graceful")
			return nil
		}
	}

	applyCreds, err := creds.Resolve(ctx, o.Cfg, st.Credentials.Apply, creds.Request{
		Phase: "apply", Stack: stackName, Context: "remote", RepoDir: o.Cfg.RepoRoot,
	}, minTTL, opts.IgnoreTTL)
	if err != nil {
		return err
	}
	if _, err := client.Approve(ctx, runner.ApproveMsg{
		RunID:      runID,
		PlanSHA256: gotSummary.Summary.PlanSHA256,
		Actor:      actor,
		ApplyCreds: applyCreds,
	}); err != nil {
		return err
	}
	fmt.Fprintf(opts.Out, "✓ approved remote run %s (safe to disconnect; re-attach with `yuba runs tail %s`)\n", runID, runID)
	finalSt, err := client.Tail(ctx, runID, stMsg.LogOffset, opts.Out, nil)
	if err != nil {
		return err
	}
	if finalSt.State != runner.StateSucceeded {
		return fmt.Errorf("remote run %s ended in state %s: %s", runID, finalSt.State, finalSt.Error)
	}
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
	}
	for _, v := range viols {
		fmt.Fprintf(w, "  ✗ GATE BLOCKED %s: %s\n", v.Address, v.Reason)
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
