package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/creds"
	"github.com/shedrachokonofua/yuba/internal/engine"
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
		os.Exit(1)
	}
}

func newRootCmd() *cobra.Command {
	var profileFlag string

	root := &cobra.Command{
		Use:           "yuba",
		Short:         "The thin, multiplayer skin on top of OpenTofu, NixOS, and Ansible",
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
			return nil
		},
	})

	// yuba plan [stack...]
	{
		var fast, local, remote, changed, skipLocal, skipWIP, ignoreTTL bool
		var targets []string
		c := &cobra.Command{
			Use:   "plan [stack...]",
			Short: "Preview redacted diff, provenance, and revert/WIP warnings",
			RunE: func(cmd *cobra.Command, args []string) error {
				cfg, store, repo, err := loadAll(cmd.Context())
				if err != nil {
					return err
				}
				orch := &orchestrator.Orchestrator{Cfg: cfg, Store: store, Repo: repo}
				return orch.RunStacks(cmd.Context(), args, orchestrator.Options{
					Mode: engine.ModePlan, Fast: fast, Targets: targets, ForceLocal: local, ForceRemote: remote,
					Changed: changed, SkipLocal: skipLocal, SkipWIP: skipWIP,
					IgnoreTTL: ignoreTTL, Out: cmd.OutOrStdout(), In: cmd.InOrStdin(),
				})
			},
		}
		c.Flags().BoolVar(&fast, "fast", false, "2-phase targeted plan (-refresh=false -> -target-file)")
		c.Flags().StringSliceVar(&targets, "target", nil, "limit plan to specific resource address(es)")
		c.Flags().BoolVar(&local, "local", false, "run locally (ignore configured remote runner)")
		c.Flags().BoolVar(&remote, "remote", false, "require remote runner execution")
		c.Flags().BoolVar(&changed, "changed", false, "only run stacks with changes since their ledger applied SHA")
		c.Flags().BoolVar(&skipLocal, "skip-local", false, "skip stacks pinned to run: local")
		c.Flags().BoolVar(&skipWIP, "skip-wip", false, "skip stacks held by another worktree's WIP or unmerged branch apply")
		c.Flags().BoolVar(&ignoreTTL, "ignore-ttl", false, "bypass credential TTL check")
		root.AddCommand(c)
	}

	// yuba apply [stack...]
	{
		var fast, local, remote, changed, skipLocal, skipWIP, take, ignoreTTL, yes bool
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
					Changed: changed, SkipLocal: skipLocal, SkipWIP: skipWIP, WaitLease: waitLease,
					AllowAddrs: allowAddrs, AckRevert: ackRevert, TakeWIP: take, IgnoreTTL: ignoreTTL,
					AutoApprove: yes, Out: cmd.OutOrStdout(), In: cmd.InOrStdin(),
				})
			},
		}
		c.Flags().BoolVar(&fast, "fast", false, "2-phase targeted plan (-refresh=false -> -target-file)")
		c.Flags().StringSliceVar(&targets, "target", nil, "limit apply to specific resource address(es) (marks stack targeted)")
		c.Flags().BoolVar(&local, "local", false, "run locally (break-glass)")
		c.Flags().BoolVar(&remote, "remote", false, "require remote runner execution")
		c.Flags().BoolVar(&changed, "changed", false, "only run stacks with changes since their ledger applied SHA")
		c.Flags().BoolVar(&skipLocal, "skip-local", false, "skip stacks pinned to run: local")
		c.Flags().BoolVar(&skipWIP, "skip-wip", false, "skip stacks held by another worktree's WIP or unmerged branch apply")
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
		var local, remote, changed, skipLocal, skipWIP, ignoreTTL, yes bool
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
					Changed: changed, SkipLocal: skipLocal, SkipWIP: skipWIP, WaitLease: waitLease,
					IgnoreTTL: ignoreTTL, AutoApprove: yes, Out: cmd.OutOrStdout(), In: cmd.InOrStdin(),
				})
			},
		}
		c.Flags().BoolVar(&local, "local", false, "run locally")
		c.Flags().BoolVar(&remote, "remote", false, "require remote runner")
		c.Flags().BoolVar(&changed, "changed", false, "only run stacks with changes since their ledger applied SHA")
		c.Flags().BoolVar(&skipLocal, "skip-local", false, "skip stacks pinned to run: local")
		c.Flags().BoolVar(&skipWIP, "skip-wip", false, "skip stacks held by another worktree's WIP or unmerged branch apply")
		c.Flags().DurationVar(&waitLease, "wait-lease", 0, "wait up to this duration for an active stack lease to clear (e.g. 10m)")
		c.Flags().BoolVar(&ignoreTTL, "ignore-ttl", false, "bypass credential TTL check")
		c.Flags().BoolVar(&yes, "yes", false, "auto-approve")
		root.AddCommand(c)
	}

	// yuba status
	root.AddCommand(&cobra.Command{
		Use:   "status",
		Short: "Overview of all stacks, mainline SHAs, active leases, WIP, and drift",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, store, _, err := loadAll(cmd.Context())
			if err != nil {
				return err
			}
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 2, 2, ' ', 0)
			fmt.Fprintln(tw, "STACK\tENGINE\tMAINLINE\tAPPLIED\tLEASE\tWIP / DEBT")
			now := time.Now().UTC()
			for _, name := range cfg.StackNames() {
				st := cfg.Stacks[name]
				head, _, err := store.GetHead(cmd.Context(), name)
				if errors.Is(err, ledger.ErrNotFound) {
					head = &ledger.Head{}
				} else if err != nil {
					return err
				}
				var activeLease *ledger.Lease
				if l, _, lerr := store.GetLease(cmd.Context(), name); lerr == nil && now.Before(l.ExpiresAt) {
					activeLease = l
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
				appliedStr, leaseStr, wipStr := formatStatusColumns(head, activeLease, liveFP, now)
				fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n",
					name, st.Engine, short(head.LastMainlineSHA), appliedStr, leaseStr, wipStr)
			}
			return tw.Flush()
		},
	})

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
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, store, repo, err := loadAll(cmd.Context())
			if err != nil {
				return err
			}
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
			fmt.Fprintln(tw, "RUN\tMODE\tSTATUS\tSHA\tACTOR\tFINISHED")
			for _, r := range recs {
				fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s/%s\t%s\n",
					r.RunID, r.Mode, r.Status, short(r.BaseSHA), r.Actor.Host, r.Actor.Worktree, r.FinishedAt.Format(time.RFC3339))
			}
			return tw.Flush()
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
			RunE: func(cmd *cobra.Command, args []string) error {
				cfg, _, _, err := loadAll(cmd.Context())
				if err != nil {
					return err
				}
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
			RunE: func(cmd *cobra.Command, args []string) error {
				cfg, _, repo, err := loadAll(cmd.Context())
				if err != nil {
					return err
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
	root.AddCommand(runsCmd)

	// yuba ledger repair <stack>
	ledgerCmd := &cobra.Command{Use: "ledger", Short: "Ledger maintenance commands"}
	ledgerCmd.AddCommand(&cobra.Command{
		Use:   "repair <stack>",
		Short: "Resync ledger pointers after a break-glass raw tofu apply",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, store, repo, err := loadAll(cmd.Context())
			if err != nil {
				return err
			}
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
			_, _, err = ledger.WriteHeadFenced(cmd.Context(), store, args[0], 0, func(h *ledger.Head) error {
				h.LastMainlineSHA = sha
				h.LastAppliedSHA = sha
				if liveFP != "" {
					h.StateFingerprint = liveFP
				}
				h.Intent = nil
				return nil
			})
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

func formatStatusColumns(head *ledger.Head, activeLease *ledger.Lease, liveFP string, now time.Time) (appliedStr, leaseStr, wipStr string) {
	appliedStr = short(head.LastAppliedSHA)
	if head.LastAppliedSHA != "" && head.LastAppliedSHA != head.LastMainlineSHA && head.LastAppliedBy != nil {
		appliedStr = fmt.Sprintf("%s (%s/%s)", appliedStr, head.LastAppliedBy.Host, head.LastAppliedBy.Worktree)
	}

	leaseStr = "-"
	if activeLease != nil {
		leaseStr = fmt.Sprintf("%s/%s (#%d)", activeLease.Holder.Host, activeLease.Holder.Worktree, activeLease.Fence)
	}

	if activeLease != nil {
		// Suppress out-of-band drift checks while a yuba lease is actively mutating state.
		wipStr = "APPLYING"
		return appliedStr, leaseStr, wipStr
	}

	wipStr = "clean"
	if liveFP != "" && head.StateFingerprint != "" && liveFP != head.StateFingerprint {
		wipStr = "DRIFT ⚠ (state moved outside yuba)"
	}
	if head.WIP != nil {
		wipStr = fmt.Sprintf("WIP %s/%s (%s)", head.WIP.Holder.Host, head.WIP.Holder.Worktree, now.Sub(head.WIP.Since).Round(time.Minute))
	} else if head.LastAppliedSHA != "" && head.LastAppliedSHA != head.LastMainlineSHA && wipStr == "clean" {
		wipStr = "branch-wip (unmerged)"
	} else if head.Targeted && wipStr == "clean" {
		wipStr = "targeted (run reconcile)"
	}
	return appliedStr, leaseStr, wipStr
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
