package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/creds"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/execution"
	"github.com/shedrachokonofua/yuba/internal/gitx"
	"github.com/shedrachokonofua/yuba/internal/ledger"
	"github.com/shedrachokonofua/yuba/internal/mcp"
	"github.com/shedrachokonofua/yuba/internal/orchestrator"
	"github.com/shedrachokonofua/yuba/internal/runner"
	"github.com/spf13/cobra"
)

var version = "dev"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := newRootCmd().ExecuteContext(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "yuba: %v\n", err)
		if (errors.Is(err, orchestrator.ErrWIPDeferred) || errors.Is(err, orchestrator.ErrUpstreamDeferred) || errors.Is(err, engine.ErrPreflightBlocked)) && !errors.Is(err, orchestrator.ErrWIPExpired) {
			os.Exit(2)
		}
		os.Exit(1)
	}
}

func newRootCmd() *cobra.Command {
	runner.BuildVersion = version
	var profileFlag string

	root := &cobra.Command{
		Use:           "yuba",
		Short:         "Plan and verify changes with OpenTofu, NixOS, Goose, and VyOS",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.PersistentFlags().StringVar(&profileFlag, "profile", "", "profile overlay from yuba.yml")

	loadAll := func(ctx context.Context) (*config.Config, ledger.Store, *gitx.Repo, error) {
		cwd, err := os.Getwd()
		if err != nil {
			return nil, nil, nil, err
		}
		cfgPath, err := config.Discover(cwd)
		if err != nil {
			return nil, nil, nil, err
		}
		cfg, err := config.Load(cfgPath, profileFlag)
		if err != nil {
			return nil, nil, nil, err
		}
		// Resolve ledger credentials via configured credential helper when requested
		// or when ambient AWS credentials are absent and an "aws" helper is configured.
		ledgerCred := cfg.Ledger.Credential
		explicitLedgerCred := ledgerCred != ""
		if !explicitLedgerCred && os.Getenv("AWS_ACCESS_KEY_ID") == "" {
			if _, ok := cfg.Credentials["aws"]; ok {
				ledgerCred = "aws"
			}
		}
		if ledgerCred != "" {
			payload, cerr := creds.Resolve(ctx, cfg, []string{ledgerCred}, creds.Request{
				Phase: "ledger", Context: "local", RepoDir: cfg.RepoRoot,
			}, 0, true)
			if cerr != nil {
				if explicitLedgerCred {
					return nil, nil, nil, fmt.Errorf("ledger credential %q: %w", ledgerCred, cerr)
				}
			} else if payload != nil {
				for k, v := range payload.Env {
					if explicitLedgerCred || os.Getenv(k) == "" {
						_ = os.Setenv(k, v)
					}
				}
			}
		}
		store, err := ledger.NewS3Store(ctx, cfg.Ledger, cfg.RepoID)
		if err != nil {
			return nil, nil, nil, err
		}
		return cfg, store, gitx.Open(cfg.RepoRoot), nil
	}

	// Keep selection strictly offline. In particular, never mint provider or
	// ledger credentials just to explain a changed file in an MR.
	root.AddCommand(&cobra.Command{
		Use:   "select [repo-relative files...]",
		Short: "Show exact watch matches and unmatched paths as JSON (offline)",
		RunE: func(cmd *cobra.Command, args []string) error {
			cwd, err := os.Getwd()
			if err != nil {
				return err
			}
			path, err := config.Discover(cwd)
			if err != nil {
				return err
			}
			cfg, err := config.Load(path, profileFlag)
			if err != nil {
				return err
			}
			result, err := cfg.SelectPaths(args)
			if err != nil {
				return err
			}
			return json.NewEncoder(cmd.OutOrStdout()).Encode(result)
		},
	})

	// yuba init
	root.AddCommand(&cobra.Command{
		Use:   "init",
		Short: "Scaffold a starter yuba.yml in the current directory",
		RunE: func(cmd *cobra.Command, args []string) error {
			dst := config.DefaultConfigFile
			if _, err := os.Stat(dst); err == nil {
				return fmt.Errorf("%s already exists", dst)
			}
			starter := `# yaml-language-server: $schema=https://raw.githubusercontent.com/shedrachokonofua/yuba/main/schemas/yuba.schema.json
version: 1
repo_id: my-infra

ledger:
  backend: s3
  bucket: ${YUBA_LEDGER_BUCKET}
  prefix: yuba/

git:
  remote: origin
  mainline: main
  wip:
    ref_prefix: refs/yuba/wip/
    ttl: 24h
    scan: [gitleaks, protect, --staged, --redact]

stacks:
  main:
    engine: tofu
    dir: tofu
    watch: ["tofu/**"]
    run: local
    gate:
      allow_replace: ["terraform_data", "null_resource"]
`
			if err := os.WriteFile(dst, []byte(starter), 0o644); err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "✓ created %s — next: run `yuba doctor`\n", dst)
			return nil
		},
	})

	// yuba doctor
	root.AddCommand(&cobra.Command{
		Use:   "doctor",
		Short: "Verify S3 CAS (412 probe), config validity, and OpenTofu lockfile platforms",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, store, _, err := loadAll(cmd.Context())
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			fmt.Fprintf(out, "✓ config valid (%s · repo_id=%s · %d stack(s))\n", cfg.ConfigPath, cfg.RepoID, len(cfg.Stacks))
			if err := store.ProbeCAS(cmd.Context()); err != nil {
				return fmt.Errorf("S3 CAS probe failed: %w", err)
			}
			fmt.Fprintf(out, "✓ S3 conditional writes verified (If-None-Match & If-Match returned 412)\n")
			for _, name := range cfg.StackNames() {
				st := cfg.Stacks[name]
				if st.Engine == "tofu" {
					lockPath := filepath.Join(cfg.RepoRoot, st.Dir, ".terraform.lock.hcl")
					if _, err := os.Stat(lockPath); err != nil {
						fmt.Fprintf(out, "⚠ stack %s: missing %s (commit multi-platform lockfile: `tofu providers lock -platform=linux_amd64 -platform=darwin_arm64`)\n", name, lockPath)
					} else {
						fmt.Fprintf(out, "✓ stack %s: lockfile present\n", name)
					}
				}
			}
			runnerNames := make([]string, 0, len(cfg.Runners))
			for name := range cfg.Runners {
				runnerNames = append(runnerNames, name)
			}
			sort.Strings(runnerNames)
			for _, name := range runnerNames {
				rc := cfg.Runners[name]
				if rerr := runner.ValidateTarget(rc); rerr != nil {
					fmt.Fprintf(out, "⚠ runner %s: %v\n", name, rerr)
				} else {
					fmt.Fprintf(out, "✓ runner %s: ssh target %s\n", name, rc.SSH)
				}
			}
			return nil
		},
	})

	// yuba plan [stack...]
	{
		var fast, local, remote, changed, skipLocal, deferWIP, ignoreTTL bool
		var targets []string
		var jsonFile string
		c := &cobra.Command{
			Use:   "plan [stack...]",
			Short: "Preview redacted diff, provenance, and revert/WIP warnings",
			RunE: func(cmd *cobra.Command, args []string) error {
				cfg, store, repo, err := loadAll(cmd.Context())
				if err != nil {
					return err
				}
				orch := &orchestrator.Orchestrator{Cfg: cfg, Store: store, Repo: repo}
				if jsonFile != "" {
					// A plan left over from an earlier run must never pass for this one.
					if err := os.Remove(jsonFile); err != nil && !errors.Is(err, os.ErrNotExist) {
						return err
					}
				}
				commit, err := repo.HeadSHA(cmd.Context())
				if err != nil {
					return err
				}
				report := planReport{Version: 1, Commit: commit, Stacks: []stackPlan{}}
				err = orch.RunStacks(cmd.Context(), args, orchestrator.Options{
					OnPlan: func(stack string, sum *engine.PlanSummary) {
						report.Stacks = append(report.Stacks, stackPlan{Stack: stack, PlanSummary: sum})
					},
					Mode: engine.ModePlan, Fast: fast, Targets: targets, ForceLocal: local, ForceRemote: remote,
					Changed: changed, SkipLocal: skipLocal, DeferWIP: deferWIP,
					IgnoreTTL: ignoreTTL, Out: cmd.OutOrStdout(), In: cmd.InOrStdin(),
				})
				if err != nil || jsonFile == "" {
					return err
				}
				raw, err := json.MarshalIndent(report, "", "  ")
				if err != nil {
					return err
				}
				return os.WriteFile(jsonFile, append(raw, '\n'), 0o600)
			},
		}
		c.Flags().BoolVar(&fast, "fast", false, "2-phase targeted plan (-refresh=false -> -target-file)")
		c.Flags().StringSliceVar(&targets, "target", nil, "limit plan to specific resource address(es)")
		c.Flags().StringVar(&jsonFile, "json", "", "also write the redacted plan to this file, once every stack has planned")
		c.Flags().BoolVar(&local, "local", false, "run locally (ignore configured remote runner)")
		c.Flags().BoolVar(&remote, "remote", false, "require remote runner execution")
		c.Flags().BoolVar(&changed, "changed", false, "only run stacks with changes since their ledger converged SHA")
		c.Flags().BoolVar(&skipLocal, "skip-local", false, "skip stacks pinned to run: local")
		c.Flags().BoolVar(&deferWIP, "defer-wip", false, "defer stacks held by active WIP (exit 2; expired WIP escalates to exit 1)")
		c.Flags().BoolVar(&ignoreTTL, "ignore-ttl", false, "bypass credential TTL check")
		root.AddCommand(c)
	}

	// yuba apply [stack...]
	{
		var fast, local, remote, changed, skipLocal, deferWIP, take, ignoreTTL, yes bool
		var waitLease time.Duration
		var targets, allowAddrs, ackRevert []string
		c := &cobra.Command{
			Use:   "apply [stack...]",
			Short: "Apply safely in patch mode (blocks delete/replace unless --allow)",
			RunE: func(cmd *cobra.Command, args []string) error {
				cfg, store, repo, err := loadAll(cmd.Context())
				if err != nil {
					return err
				}
				orch := &orchestrator.Orchestrator{Cfg: cfg, Store: store, Repo: repo}
				return orch.RunStacks(cmd.Context(), args, orchestrator.Options{
					Mode: engine.ModePatch, Fast: fast, Targets: targets, ForceLocal: local, ForceRemote: remote,
					Changed: changed, SkipLocal: skipLocal, DeferWIP: deferWIP, WaitLease: waitLease,
					AllowAddrs: allowAddrs, AckRevert: ackRevert, TakeWIP: take, IgnoreTTL: ignoreTTL,
					AutoApprove: yes, Out: cmd.OutOrStdout(), In: cmd.InOrStdin(),
				})
			},
		}
		c.Flags().BoolVar(&fast, "fast", false, "2-phase targeted plan (-refresh=false -> -target-file)")
		c.Flags().StringSliceVar(&targets, "target", nil, "limit apply to specific resource address(es) (marks stack targeted)")
		c.Flags().BoolVar(&local, "local", false, "run locally (break-glass)")
		c.Flags().BoolVar(&remote, "remote", false, "require remote runner execution")
		c.Flags().BoolVar(&changed, "changed", false, "only run stacks with changes since their ledger converged SHA")
		c.Flags().BoolVar(&skipLocal, "skip-local", false, "skip stacks pinned to run: local")
		c.Flags().BoolVar(&deferWIP, "defer-wip", false, "defer stacks held by active WIP and exit 2 (expired WIP escalates to exit 1)")
		c.Flags().DurationVar(&waitLease, "wait-lease", 0, "wait up to this duration for an active stack lease to clear (e.g. 10m)")
		c.Flags().StringSliceVar(&allowAddrs, "allow", nil, "explicitly allow delete/replace on resource address")
		c.Flags().StringSliceVar(&ackRevert, "ack-revert", nil, "explicitly acknowledge reverting mainline changes")
		c.Flags().BoolVar(&take, "take", false, "take over an active WIP lease")
		c.Flags().BoolVar(&ignoreTTL, "ignore-ttl", false, "bypass credential TTL check")
		c.Flags().BoolVar(&yes, "yes", false, "auto-approve without interactive prompt")
		root.AddCommand(c)
	}

	// yuba reconcile [stack...]
	{
		var local, remote, changed, skipLocal, deferWIP, ignoreTTL, yes bool
		var waitLease time.Duration
		c := &cobra.Command{
			Use:   "reconcile [stack...]",
			Short: "Full-parity converge from clean detached origin/main (allows deletes, clears WIP)",
			RunE: func(cmd *cobra.Command, args []string) error {
				cfg, store, repo, err := loadAll(cmd.Context())
				if err != nil {
					return err
				}
				orch := &orchestrator.Orchestrator{Cfg: cfg, Store: store, Repo: repo}
				return orch.RunStacks(cmd.Context(), args, orchestrator.Options{
					Mode: engine.ModeReconcile, ForceLocal: local, ForceRemote: remote,
					Changed: changed, SkipLocal: skipLocal, DeferWIP: deferWIP, WaitLease: waitLease,
					IgnoreTTL: ignoreTTL, AutoApprove: yes, Out: cmd.OutOrStdout(), In: cmd.InOrStdin(),
				})
			},
		}
		c.Flags().BoolVar(&local, "local", false, "run locally")
		c.Flags().BoolVar(&remote, "remote", false, "require remote runner")
		c.Flags().BoolVar(&changed, "changed", false, "only run stacks with changes since their ledger converged SHA")
		c.Flags().BoolVar(&skipLocal, "skip-local", false, "skip stacks pinned to run: local")
		c.Flags().BoolVar(&deferWIP, "defer-wip", false, "defer stacks held by active WIP and exit 2 (expired WIP escalates to exit 1)")
		c.Flags().DurationVar(&waitLease, "wait-lease", 0, "wait up to this duration for an active stack lease to clear (e.g. 10m)")
		c.Flags().BoolVar(&ignoreTTL, "ignore-ttl", false, "bypass credential TTL check")
		c.Flags().BoolVar(&yes, "yes", false, "auto-approve")
		root.AddCommand(c)
	}

	// yuba status [--why]
	{
		var why bool
		statusCmd := &cobra.Command{
			Use:   "status",
			Short: "Overview of all stacks, mainline SHAs, active leases, WIP, and drift",
			RunE: func(cmd *cobra.Command, args []string) error {
				cfg, store, repo, err := loadAll(cmd.Context())
				if err != nil {
					return err
				}
				mainlineSHA, _ := repo.MainlineSHA(cmd.Context(), cfg.Git.Remote, cfg.Git.Mainline)
				headSHA, _ := repo.HeadSHA(cmd.Context())
				checker := &orchestrator.Orchestrator{Cfg: cfg, Repo: repo, Store: store}
				landed := map[string]bool{}
				heads := map[string]*ledger.Head{}
				for _, name := range cfg.StackNames() {
					head, _, herr := store.GetHead(cmd.Context(), name)
					if errors.Is(herr, ledger.ErrNotFound) {
						head = &ledger.Head{}
					} else if herr != nil {
						return herr
					}
					landed[name], _ = checker.WIPResolvedOnMainline(cmd.Context(), name, head, mainlineSHA, headSHA)
					heads[name] = head
				}

				tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 2, 2, ' ', 0)
				fmt.Fprintln(tw, "STACK\tENGINE\tMAINLINE\tAPPLIED\tLEASE\tSTATUS")
				now := time.Now().UTC()
				var notes []string
				for _, name := range cfg.StackNames() {
					st := cfg.Stacks[name]
					head := heads[name]
					var activeLease *ledger.Lease
					if l, _, lerr := store.GetLease(cmd.Context(), name); lerr == nil && now.Before(l.ExpiresAt) {
						activeLease = l
					} else if lerr != nil && !errors.Is(lerr, ledger.ErrNotFound) {
						return fmt.Errorf("read %s lease: %w", name, lerr)
					}
					var liveFP string
					if activeLease == nil && st.StateKey != "" && head.StateFingerprint != "" {
						sb := st.StateBucket
						if sb == "" {
							sb = cfg.Ledger.Bucket
						}
						if fp, ferr := store.HeadObjectFingerprint(cmd.Context(), sb, st.StateKey); ferr == nil {
							liveFP = fp
						}
					}
					appliedMerged := false
					if mainlineSHA != "" && head.LastAppliedSHA != "" && head.LastAppliedSHA != head.LastMainlineSHA {
						if ok, aerr := repo.IsAncestor(cmd.Context(), head.LastAppliedSHA, mainlineSHA); aerr == nil && ok {
							appliedMerged = true
						}
					}
					var deferredBy string
					for _, dep := range st.DependsOn {
						dh := heads[dep]
						if dh != nil && dh.WIP != nil && !landed[dep] && dh.OutputsDivergedFromMainline() {
							deferredBy = dep
							break
						}
					}
					appliedStr, leaseStr, statusStr, whyNote := formatStatusRow(name, head, activeLease, liveFP, appliedMerged, deferredBy, now)
					if landed[name] && head.Intent == nil && head.PendingAudit == nil && head.RecoveryDebt == "" && (liveFP == "" || liveFP == head.StateFingerprint) {
						statusStr = "WIP landed · awaiting convergence"
						whyNote = fmt.Sprintf("• %s: snapshot inputs match mainline and HEAD. A clean full run can clear the lease.", name)
					}
					fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n",
						name, st.Engine, short(head.LastMainlineSHA), appliedStr, leaseStr, statusStr)
					if why && whyNote != "" {
						notes = append(notes, whyNote)
					}
				}
				if err := tw.Flush(); err != nil {
					return err
				}
				if len(notes) > 0 {
					fmt.Fprintln(cmd.OutOrStdout(), "")
					for _, n := range notes {
						fmt.Fprintln(cmd.OutOrStdout(), n)
					}
				}
				return nil
			},
		}
		statusCmd.Flags().BoolVar(&why, "why", false, "explain non-converged stacks and recovery actions")
		root.AddCommand(statusCmd)
	}

	// yuba resume [stack]
	root.AddCommand(&cobra.Command{
		Use:   "resume [stack]",
		Short: "Fetch an active WIP snapshot ref from the canonical remote onto this machine",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, store, repo, err := loadAll(cmd.Context())
			if err != nil {
				return err
			}
			stackName := cfg.StackNames()[0]
			if len(args) == 1 {
				stackName = args[0]
			}
			head, _, err := store.GetHead(cmd.Context(), stackName)
			if err != nil {
				return err
			}
			if head.WIP == nil {
				return fmt.Errorf("stack %q has no active WIP snapshot", stackName)
			}
			sha, err := repo.FetchWIPRef(cmd.Context(), cfg.Git.Remote, head.WIP.SnapshotRef)
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "✓ fetched %s -> %s (by %s/%s)\n  Inspect with: git checkout -b wip-%s %s\n",
				head.WIP.SnapshotRef, short(sha), head.WIP.Holder.Host, head.WIP.Holder.Worktree, stackName, short(sha))
			return nil
		},
	})

	// yuba wip drop [stack]
	wipCmd := &cobra.Command{Use: "wip", Short: "Manage active WIP leases"}
	wipCmd.AddCommand(&cobra.Command{
		Use:   "drop <stack>",
		Short: "Clear a stale WIP lease and remove its hidden remote ref",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) (result error) {
			cfg, store, repo, err := loadAll(cmd.Context())
			if err != nil {
				return err
			}
			audit := orchestrator.AuditAction(cmd.Context(), "wip.drop", cfg.RepoID, orchestrator.CurrentActor(repo), args[0])
			defer func() { audit(result) }()
			stackName := args[0]
			var ref string
			_, _, err = ledger.WriteHeadFenced(cmd.Context(), store, stackName, 0, func(h *ledger.Head) error {
				if h.WIP != nil {
					ref = h.WIP.SnapshotRef
					h.WIP = nil
				}
				return nil
			})
			if err != nil {
				return err
			}
			if ref != "" {
				_ = repo.DeleteRemoteRef(cmd.Context(), cfg.Git.Remote, ref)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "✓ cleared WIP lease for %s\n", stackName)
			return nil
		},
	})
	wipCmd.AddCommand(&cobra.Command{
		Use:   "renew <stack>",
		Short: "Extend an active or expired WIP lease by the configured WIP TTL",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) (result error) {
			cfg, store, repo, err := loadAll(cmd.Context())
			if err != nil {
				return err
			}
			audit := orchestrator.AuditAction(cmd.Context(), "wip.renew", cfg.RepoID, orchestrator.CurrentActor(repo), args[0])
			defer func() { audit(result) }()
			stackName := args[0]
			var newExp time.Time
			_, _, err = ledger.WriteHeadFenced(cmd.Context(), store, stackName, 0, func(h *ledger.Head) error {
				if h.WIP == nil {
					return fmt.Errorf("stack %q has no active WIP lease to renew", stackName)
				}
				newExp = time.Now().UTC().Add(cfg.Git.WIP.ParsedTTL())
				h.WIP.ExpiresAt = newExp
				return nil
			})
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "✓ renewed WIP lease for %s until %s\n", stackName, newExp.Format(time.RFC3339))
			return nil
		},
	})
	root.AddCommand(wipCmd)

	// yuba runs [list|tail|approve|cancel]
	runsCmd := &cobra.Command{Use: "runs", Short: "Inspect, re-attach to, approve, or cancel runs"}
	runsCmd.AddCommand(&cobra.Command{
		Use:   "list <stack>",
		Short: "List recent immutable run records from the S3 ledger",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			_, store, _, err := loadAll(cmd.Context())
			if err != nil {
				return err
			}
			recs, err := store.ListRuns(cmd.Context(), args[0], 20)
			if err != nil {
				return err
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 2, 2, ' ', 0)
			fmt.Fprintln(tw, "RUN\tMODE\tSTATUS\tSHA\tACTOR\tFINISHED\tOUTCOME\tREASON\tINVOCATION\tJOB")
			for _, r := range recs {
				fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s/%s\t%s\t%s\t%s\t%s\t%s\n",
					r.RunID, r.Mode, r.Status, short(r.BaseSHA), r.Actor.Host, r.Actor.Worktree, r.FinishedAt.Format(time.RFC3339), r.Outcome, r.Reason, r.InvocationID, r.CIJob)
			}
			if err := tw.Flush(); err != nil {
				return err
			}
			for _, r := range recs {
				if r.Status != "SUCCEEDED" && len(r.Receipts) > 0 {
					fmt.Fprintf(cmd.OutOrStdout(), "\nreceipts of %s:\n", r.RunID)
					printReceipts(cmd.OutOrStdout(), r.Receipts)
				}
			}
			return nil
		},
	})
	runsCmd.AddCommand(&cobra.Command{
		Use:   "show <run-id>",
		Short: "Inspect a live remote run's state, plan SHA, and redacted summary",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, _, _, err := loadAll(cmd.Context())
			if err != nil {
				return err
			}
			rc, ok := cfg.Runners[cfg.Defaults.Runner]
			if !ok {
				return fmt.Errorf("no default remote runner configured")
			}
			st, err := (&runner.SSHClient{Target: rc}).Status(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			fmt.Fprintf(out, "run: %s  stack: %s  state: %s  actor: %s/%s\n", st.RunID, st.Stack, st.State, st.Actor.Host, st.Actor.Worktree)
			if st.PlanSHA256 != "" {
				fmt.Fprintf(out, "plan_sha256: %s\n", st.PlanSHA256)
			}
			if st.Summary != nil {
				fmt.Fprintf(out, "changes: +%d ~%d -%d ±%d\n", st.Summary.Add, st.Summary.Change, st.Summary.Destroy, st.Summary.Replace)
				for _, c := range st.Summary.Changes {
					fmt.Fprintf(out, "  %-14v %s\n", c.Actions, c.Address)
				}
			}
			if st.Error != "" {
				fmt.Fprintf(out, "error: %s\n", st.Error)
			}
			return nil
		},
	})
	runsCmd.AddCommand(&cobra.Command{
		Use:   "tail <run-id>",
		Short: "Re-attach byte-exact to a live remote run from any laptop",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, _, _, err := loadAll(cmd.Context())
			if err != nil {
				return err
			}
			rc, ok := cfg.Runners[cfg.Defaults.Runner]
			if !ok {
				return fmt.Errorf("no default remote runner configured")
			}
			client := &runner.SSHClient{Target: rc}
			st, err := client.Tail(cmd.Context(), args[0], 0, cmd.OutOrStdout(), nil)
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "\nrun %s: %s\n", st.RunID, st.State)
			return nil
		},
	})
	{
		var force, kill bool
		cancelCmd := &cobra.Command{
			Use:   "cancel <run-id>",
			Short: "Gracefully cancel a live remote run (SIGINT x1, --force SIGINT x2, --kill stop unit)",
			Args:  cobra.ExactArgs(1),
			RunE: func(cmd *cobra.Command, args []string) (result error) {
				cfg, _, repo, err := loadAll(cmd.Context())
				if err != nil {
					return err
				}
				audit := orchestrator.AuditAction(cmd.Context(), "runs.cancel", cfg.RepoID, orchestrator.CurrentActor(repo), args[0])
				defer func() { audit(result) }()
				rc, ok := cfg.Runners[cfg.Defaults.Runner]
				if !ok {
					return fmt.Errorf("no default remote runner configured")
				}
				mode := "graceful"
				if kill {
					mode = "kill"
				} else if force {
					mode = "force"
				}
				st, err := (&runner.SSHClient{Target: rc}).Cancel(cmd.Context(), args[0], mode)
				if err != nil {
					return err
				}
				fmt.Fprintf(cmd.OutOrStdout(), "run %s: %s\n", st.RunID, st.State)
				return nil
			},
		}
		cancelCmd.Flags().BoolVar(&force, "force", false, "send second SIGINT")
		cancelCmd.Flags().BoolVar(&kill, "kill", false, "stop systemd unit immediately")
		runsCmd.AddCommand(cancelCmd)
	}
	{
		var planSHA, stackName string
		appCmd := &cobra.Command{
			Use:   "approve <run-id>",
			Short: "Approve a remote AWAITING run from any laptop (mints apply creds now)",
			Args:  cobra.ExactArgs(1),
			RunE: func(cmd *cobra.Command, args []string) (result error) {
				cfg, _, repo, err := loadAll(cmd.Context())
				if err != nil {
					return err
				}
				actor := orchestrator.CurrentActor(repo)
				audit := orchestrator.AuditAction(cmd.Context(), "runs.approve", cfg.RepoID, actor, args[0])
				defer func() { audit(result) }()
				if actor.Kind == "agent" {
					return errors.New("agents cannot approve runs")
				}
				rc, ok := cfg.Runners[cfg.Defaults.Runner]
				if !ok {
					return fmt.Errorf("no default remote runner configured")
				}
				st, ok := cfg.Stacks[stackName]
				if !ok {
					return fmt.Errorf("specify --stack for credential lookup")
				}
				applyCreds, err := creds.Resolve(cmd.Context(), cfg, st.Credentials.Apply, creds.Request{
					Phase: "apply", Stack: stackName, Context: "remote", RepoDir: cfg.RepoRoot,
				}, st.ParsedMaxDuration(cfg.Defaults.ParsedMaxDuration()), false)
				if err != nil {
					return err
				}
				res, err := (&runner.SSHClient{Target: rc}).Approve(cmd.Context(), runner.ApproveMsg{
					RunID: args[0], PlanSHA256: planSHA, Actor: orchestrator.CurrentActor(repo), ApplyCreds: applyCreds,
				})
				if err != nil {
					return err
				}
				fmt.Fprintf(cmd.OutOrStdout(), "✓ approved %s -> %s\n", res.RunID, res.State)
				return nil
			},
		}
		appCmd.Flags().StringVar(&planSHA, "plan-sha", "", "expected sha256(plan.bin)")
		appCmd.Flags().StringVar(&stackName, "stack", "", "stack name")
		_ = appCmd.MarkFlagRequired("plan-sha")
		_ = appCmd.MarkFlagRequired("stack")
		runsCmd.AddCommand(appCmd)
	}
	runsCmd.AddCommand(&cobra.Command{
		Use: "history [invocation-id]", Short: "Show cross-stack outcomes for recent mutating invocations", Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			_, store, _, err := loadAll(cmd.Context())
			if err != nil {
				return err
			}
			var records []ledger.RunRecord
			if len(args) == 1 {
				id, err := hex.DecodeString(args[0])
				if err != nil || len(id) != 16 {
					return errors.New("expected a 32-digit hexadecimal invocation ID")
				}
				r, err := store.GetRunRecord(cmd.Context(), ledger.InvocationLog, hex.EncodeToString(id))
				if err != nil {
					return err
				}
				records = []ledger.RunRecord{*r}
			} else {
				records, err = store.ListRuns(cmd.Context(), ledger.InvocationLog, 20)
				if err != nil {
					return err
				}
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 2, 2, ' ', 0)
			for _, r := range records {
				fmt.Fprintf(tw, "%s\t%s\t%s\t%s\tjob %s\t%s\n", r.InvocationID, r.Mode, r.Outcome, short(r.BaseSHA), r.CIJob, r.FinishedAt.Format(time.RFC3339))
				for _, st := range r.Stacks {
					fmt.Fprintf(tw, "  %s\t%s\t%s\t%s\t%dms\n", st.Stack, st.Outcome, st.Reason, st.RunID, st.DurationMS)
				}
			}
			return tw.Flush()
		}})
	root.AddCommand(runsCmd)

	// yuba ledger repair <stack>
	ledgerCmd := &cobra.Command{Use: "ledger", Short: "Ledger maintenance commands"}
	ledgerCmd.AddCommand(&cobra.Command{
		Use:   "repair <stack>",
		Short: "Accept inspected live state after a break-glass apply or an interrupted run (keeps its receipts)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) (result error) {
			cfg, store, repo, err := loadAll(cmd.Context())
			if err != nil {
				return err
			}
			audit := orchestrator.AuditAction(cmd.Context(), "ledger.repair", cfg.RepoID, orchestrator.CurrentActor(repo), args[0])
			defer func() { audit(result) }()
			sha, err := repo.HeadSHA(cmd.Context())
			if err != nil {
				return err
			}
			var liveFP string
			if st, ok := cfg.Stacks[args[0]]; ok && st.StateKey != "" {
				sb := st.StateBucket
				if sb == "" {
					sb = cfg.Ledger.Bucket
				}
				liveFP, _ = store.HeadObjectFingerprint(cmd.Context(), sb, st.StateKey)
			}
			record, err := execution.Repair(cmd.Context(), store, args[0], cfg.RepoID, sha, liveFP, orchestrator.CurrentActor(repo))
			if record != nil {
				fmt.Fprintf(cmd.OutOrStdout(), "interrupted run %s:\n", record.RunID)
				printReceipts(cmd.OutOrStdout(), record.Receipts)
			}
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "✓ repaired ledger for %s at %s\n", args[0], short(sha))
			return nil
		},
	})
	root.AddCommand(ledgerCmd)

	// yuba mcp (strictly read-only MCP server over stdio)
	root.AddCommand(&cobra.Command{
		Use:   "mcp",
		Short: "Start the strictly read-only MCP server over stdio for AI agents",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, store, repo, err := loadAll(cmd.Context())
			if err != nil {
				return err
			}
			srv := &mcp.Server{Cfg: cfg, Store: store, Repo: repo}
			return srv.Serve(cmd.Context(), cmd.InOrStdin(), cmd.OutOrStdout())
		},
	})

	// yuba runner [ssh|supervise]
	runnerCmd := &cobra.Command{Use: "runner", Short: "Remote runner subcommands (used by sshd ForceCommand & systemd)"}
	runnerCmd.AddCommand(&cobra.Command{
		Use:   "ssh",
		Short: "ForceCommand SSH bridge for remote runner",
		RunE: func(cmd *cobra.Command, args []string) error {
			return runner.ServeSSHBridge(cmd.Context(), cmd.InOrStdin(), cmd.OutOrStdout())
		},
	})
	runnerCmd.AddCommand(&cobra.Command{
		Use:   "supervise <run-id>",
		Short: "Run supervisor inside yuba-run@<id>.service",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			runID := args[0]
			sockPath := filepath.Join("/run/yuba-run", runID, "control.sock")
			logPath := filepath.Join("/run/yuba/runs", runID, "output.log")
			tracker := &engine.ProcessTracker{}
			exec := &runner.RealExecutor{MirrorDir: "/var/cache/yuba/providers", Tracker: tracker}
			sup := runner.NewSupervisor(runID, sockPath, logPath, exec)
			sup.Tracker = tracker
			return sup.Serve(cmd.Context())
		},
	})
	root.AddCommand(runnerCmd)

	// yuba version
	root.AddCommand(&cobra.Command{
		Use:   "version",
		Short: "Print yuba version",
		Run: func(cmd *cobra.Command, args []string) {
			fmt.Fprintf(cmd.OutOrStdout(), "yuba %s\n", version)
		},
	})

	return root
}

func printReceipts(w io.Writer, receipts []ledger.Receipt) {
	for _, r := range receipts {
		fmt.Fprintf(w, "  %s  %s  %s  %s\n", r.At.Format(time.RFC3339), r.Target, r.Phase, r.Outcome)
	}
}

func formatStatusRow(
	stackName string,
	head *ledger.Head,
	activeLease *ledger.Lease,
	liveFP string,
	appliedMerged bool,
	deferredBy string,
	now time.Time,
) (appliedStr, leaseStr, statusStr, whyNote string) {
	appliedStr = short(head.LastAppliedSHA)
	if head.LastAppliedSHA != "" && head.LastAppliedSHA != head.LastMainlineSHA && head.LastAppliedBy != nil {
		appliedStr = fmt.Sprintf("%s (%s/%s)", appliedStr, head.LastAppliedBy.Host, head.LastAppliedBy.Worktree)
	}

	leaseStr = "-"
	if activeLease != nil {
		leaseStr = fmt.Sprintf("%s/%s (#%d)", activeLease.Holder.Host, activeLease.Holder.Worktree, activeLease.Fence)
		return appliedStr, leaseStr, "APPLYING", fmt.Sprintf("• %s: active lease held by %s/%s (run %s)", stackName, activeLease.Holder.Host, activeLease.Holder.Worktree, activeLease.RunID)
	}

	statusStr = "converged"
	if liveFP != "" && head.StateFingerprint != "" && liveFP != head.StateFingerprint {
		statusStr = "DRIFT ⚠ (state moved outside yuba)"
		whyNote = fmt.Sprintf("• %s: remote state changed outside yuba; review and run `yuba ledger repair %s`", stackName, stackName)
	}
	if head.Intent != nil {
		statusStr = "apply intent " + head.Intent.RunID
		whyNote = fmt.Sprintf("• %s: check lease, runner and state for %s before any explicit ledger repair", stackName, head.Intent.RunID)
	} else if head.PendingAudit != nil {
		statusStr = "pending audit " + head.PendingAudit.RunID
		whyNote = fmt.Sprintf("• %s: next guarded run retries the receipt for %s", stackName, head.PendingAudit.RunID)
	} else if head.RecoveryDebt != "" {
		statusStr = fmt.Sprintf("FAILED (%s)", head.RecoveryDebt)
		whyNote = fmt.Sprintf("• %s: %s — fix and re-run `yuba apply %s`", stackName, head.RecoveryDebt, stackName)
	} else if head.WIP != nil {
		age := now.Sub(head.WIP.Since).Round(time.Minute)
		if head.WIP.IsExpired(now) {
			statusStr = fmt.Sprintf("WIP EXPIRED · %s/%s · %s", head.WIP.Holder.Host, head.WIP.Holder.Worktree, age)
			whyNote = fmt.Sprintf("• %s: WIP lease expired (%s); merge to main, run `yuba wip renew %s`, or `yuba wip drop %s`", stackName, head.WIP.SnapshotRef, stackName, stackName)
		} else {
			statusStr = fmt.Sprintf("WIP · %s/%s · %s", head.WIP.Holder.Host, head.WIP.Holder.Worktree, age)
			whyNote = fmt.Sprintf("• %s: active WIP by %s/%s (ref %s); merge to main or run `yuba resume %s`", stackName, head.WIP.Holder.Host, head.WIP.Holder.Worktree, head.WIP.SnapshotRef, stackName)
		}
	} else if head.LastAppliedSHA != "" && head.LastAppliedSHA != head.LastMainlineSHA && statusStr == "converged" {
		if appliedMerged {
			statusStr = "merged · awaiting converge"
			whyNote = fmt.Sprintf("• %s: %s is already merged to main; next apply will advance mainline pointer", stackName, short(head.LastAppliedSHA))
		} else {
			statusStr = "branch-wip (unmerged)"
			whyNote = fmt.Sprintf("• %s: live commit %s is not yet on main; merge branch to converge", stackName, short(head.LastAppliedSHA))
		}
	} else if deferredBy != "" && statusStr == "converged" {
		statusStr = fmt.Sprintf("deferred by %s (outputs diverged)", deferredBy)
		whyNote = fmt.Sprintf("• %s: upstream %s has WIP with divergent outputs; resolve %s first", stackName, deferredBy, deferredBy)
	} else if head.Targeted && statusStr == "converged" {
		statusStr = "targeted (verification due)"
		whyNote = fmt.Sprintf("• %s: verify with a full clean `yuba apply %s` no-op or explicitly reconcile", stackName, stackName)
	}
	return appliedStr, leaseStr, statusStr, whyNote
}

func short(s string) string {
	if s == "" {
		return "-"
	}
	if len(s) > 8 {
		return s[:8]
	}
	return s
}

// planReport is what `yuba plan --json` writes: names and actions, never values.
type planReport struct {
	Version int         `json:"version"`
	Commit  string      `json:"commit"`
	Stacks  []stackPlan `json:"stacks"`
}

type stackPlan struct {
	Stack string `json:"stack"`
	*engine.PlanSummary
}
