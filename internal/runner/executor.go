package runner

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/creds"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/execution"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

// RealExecutor executes plans and applies inside `yuba-run@<id>.service`.
type RealExecutor struct {
	MirrorDir   string
	Tracker     *engine.ProcessTracker
	planEncHCL  string // ephemeral per-run TF_ENCRYPTION held strictly in RAM
	workDir     string
	cfg         *config.Config
	stack       config.StackConfig
	adapter     engine.Adapter
	session     *execution.Session
	noop        bool
	cleanupPlan func()
	startedAt   time.Time
}

func (e *RealExecutor) RunPlan(ctx context.Context, req *SubmitMsg, out io.Writer) (*engine.PlanArtifact, *engine.PlanSummary, []engine.GateViolation, error) {
	e.startedAt = time.Now().UTC()
	wd, err := os.MkdirTemp("", "yuba-work-*")
	if err != nil {
		return nil, nil, nil, err
	}
	e.workDir = wd

	if err := untarSafe(req.BundleTar, wd); err != nil {
		return nil, nil, nil, fmt.Errorf("unpack bundle: %w", err)
	}
	cfgPath, err := config.Discover(wd)
	if err != nil {
		return nil, nil, nil, err
	}
	cfg, err := config.Load(cfgPath, "")
	if err != nil {
		return nil, nil, nil, err
	}
	if req.Ledger != nil {
		cfg.Ledger = *req.Ledger
	}
	st, ok := cfg.Stacks[req.Stack]
	if !ok {
		return nil, nil, nil, fmt.Errorf("unknown stack %q", req.Stack)
	}
	if len(req.BackendConfig) > 0 {
		st.BackendConfig = req.BackendConfig
	}
	if st.Run == "local" {
		return nil, nil, nil, fmt.Errorf("stack %q is marked run: local; refusing remote execution", req.Stack)
	}
	if req.Mode != engine.ModePlan && st.PreviewOnly() {
		return nil, nil, nil, engine.ErrPreviewOnly
	}
	adp, err := engine.New(st.Engine)
	if err != nil {
		return nil, nil, nil, err
	}
	e.cfg = cfg
	e.stack = st
	e.adapter = adp

	credEnv, cleanup, err := creds.Materialize(wd, req.PlanCreds)
	if err != nil {
		return nil, nil, nil, err
	}
	defer cleanup()

	// Encrypt plan.bin in PrivateTmp using an ephemeral RAM-only AES-GCM key (OpenTofu TF_ENCRYPTION).
	if st.Engine == "tofu" && credEnv["TF_ENCRYPTION"] == "" {
		if enc, eerr := engine.EphemeralPlanEncryptionEnv(); eerr == nil {
			e.planEncHCL = enc
			credEnv["TF_ENCRYPTION"] = enc
		}
	}

	// Initialize S3 store & acquire fenced lease (with background heartbeat) for mutating runs.
	if req.Mode != engine.ModePlan {
		if !req.Receipts {
			return nil, nil, nil, errors.New("client lacks apply receipts; upgrade the client before applying")
		}
		if req.Actor.Kind == "agent" {
			return nil, nil, nil, fmt.Errorf("agents are restricted to plans")
		}
		if _, ok := req.Proof.Heads[req.Stack]; !ok {
			return nil, nil, nil, fmt.Errorf("missing ledger proof; upgrade the submitting client")
		}
		// AWS configuration is loaded in this per-run process. Restore the
		// environment before entering the approval wait.
		for k, v := range credEnv {
			if !strings.HasPrefix(k, "AWS_") {
				continue
			}
			old, exists := os.LookupEnv(k)
			defer func() {
				if exists {
					_ = os.Setenv(k, old)
				} else {
					_ = os.Unsetenv(k)
				}
			}()
			if err := os.Setenv(k, v); err != nil {
				return nil, nil, nil, err
			}
		}
		store, serr := ledger.NewS3Store(ctx, cfg.Ledger, cfg.RepoID)
		if serr != nil {
			return nil, nil, nil, serr
		}
		lease, etag, lerr := store.AcquireLease(ctx, req.Stack, req.RunID, req.Actor, cfg.Ledger.ParsedLeaseTTL())
		if lerr != nil {
			return nil, nil, nil, lerr
		}
		guard := ledger.Keep(ctx, store, lease, etag, cfg.Ledger.ParsedLeaseTTL())
		bucket := st.StateBucket
		if bucket == "" {
			bucket = cfg.Ledger.Bucket
		}
		e.session = &execution.Session{Store: store, Guard: guard, Proof: req.Proof, Dependencies: st.DependsOn, StateBucket: bucket, StateKey: st.StateKey,
			Record: ledger.RunRecord{RunID: req.RunID, RepoID: cfg.RepoID, Stack: req.Stack, Engine: st.Engine, Mode: string(req.Mode), Runner: "remote", Actor: req.Actor, BaseSHA: req.BaseSHA, WIP: req.WIP, StartedAt: e.startedAt}}
		if req.WIP {
			e.session.WIP = &ledger.WIPLease{Holder: req.Actor, SnapshotRef: req.WIPRef, SnapshotSHA: req.WIPSnapshotSHA, TreeID: req.TreeID, BaseSHA: req.BaseSHA, Since: e.startedAt, ExpiresAt: e.startedAt.Add(cfg.Git.WIP.ParsedTTL())}
		}
		if err := e.session.Open(); err != nil {
			return nil, nil, nil, err
		}
		if err := e.session.Admit(&st, cfg.Stacks); err != nil {
			return nil, nil, nil, err
		}
		ctx = guard.Context
	}
	mirrorDir := ""
	if e.MirrorDir != "" {
		if entries, derr := os.ReadDir(e.MirrorDir); derr == nil && len(entries) > 0 {
			mirrorDir = e.MirrorDir
		}
	}

	art, sum, err := adp.Plan(ctx, st, engine.PlanOptions{
		WorkDir:   wd,
		Env:       credEnv,
		Fast:      req.Fast,
		Targets:   req.Targets,
		Mode:      req.Mode,
		MirrorDir: mirrorDir,
		Tracker:   e.Tracker,
		Out:       out,
	})
	if err != nil {

		return nil, nil, nil, err
	}

	e.cleanupPlan = art.Cleanup
	allowAddrs := map[string]bool{}
	for _, a := range req.AllowAddrs {
		allowAddrs[a] = true
	}
	allowReplace := map[string]bool{}
	for _, a := range st.Gate.AllowReplace {
		allowReplace[a] = true
	}
	viols := engine.EvaluateGate(sum, engine.GatePolicy{
		Mode:         req.Mode,
		Remote:       true,
		AllowAddrs:   allowAddrs,
		AllowReplace: allowReplace,
		ProtectGlobs: st.Gate.Protect,
	})
	if e.session != nil && len(viols) == 0 {
		e.session.Planned(art, sum)
		if e.session.SkipApply() {
			var hash string
			if hasher, ok := adp.(engine.OutputsHasher); ok {
				hash, _ = hasher.HashOutputs(ctx, st, wd, credEnv)
			}
			if err := e.session.Finish(&engine.ApplyResult{OutputsSHA256: hash}, nil, true); err != nil {
				return nil, nil, nil, err
			}
			e.noop = true
		}
	}
	return art, sum, viols, nil
}

func (e *RealExecutor) RunApply(ctx context.Context, req *SubmitMsg, art *engine.PlanArtifact, applyCreds *creds.Payload, out io.Writer) (*engine.ApplyResult, error) {
	if e.session == nil {
		return nil, fmt.Errorf("no active execution lease")
	}
	credEnv, cleanup, err := creds.Materialize(e.workDir, applyCreds)
	if err != nil {
		return nil, err
	}
	defer cleanup()
	if e.planEncHCL != "" && credEnv["TF_ENCRYPTION"] == "" {
		credEnv["TF_ENCRYPTION"] = e.planEncHCL
	}

	if err := e.session.Begin(req.Approver); err != nil {
		return nil, err
	}
	return e.session.Apply(e.adapter, e.stack, art, engine.ApplyOptions{
		WorkDir: e.workDir,
		Env:     credEnv,
		Tracker: e.Tracker,
		Out:     out,
	}, req.ClientHook)
}

func (e *RealExecutor) LeaseDone() <-chan struct{} {
	if e.session == nil {
		return nil
	}
	return e.session.Guard.Context.Done()
}

func (e *RealExecutor) Noop() bool { return e.noop }

// StopOnCancel reports whether cancelling an apply is safe without a child
// process to signal. A NixOS activation then rolls back and verifies the host.
func (e *RealExecutor) StopOnCancel() bool { return e.stack.Engine == "nixos" }

func (e *RealExecutor) Close() error {
	if e.cleanupPlan != nil {
		e.cleanupPlan()
		e.cleanupPlan = nil
	}
	e.planEncHCL = ""
	var err error
	if e.session != nil {
		err = e.session.Guard.Close()
		e.session = nil
	}
	if e.workDir != "" {
		err = errors.Join(err, os.RemoveAll(e.workDir))
		e.workDir = ""
	}
	return err
}

func untarSafe(raw []byte, dst string) error {
	tr := tar.NewReader(bytes.NewReader(raw))
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		clean := filepath.Clean(hdr.Name)
		if filepath.IsAbs(clean) || strings.HasPrefix(clean, "..") {
			return fmt.Errorf("unsafe tar entry %q", hdr.Name)
		}
		target := filepath.Join(dst, clean)
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o750); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(target), 0o750); err != nil {
				return err
			}
			f, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, os.FileMode(hdr.Mode)&0o777)
			if err != nil {
				return err
			}
			if _, err := io.Copy(f, io.LimitReader(tr, 256*1024*1024)); err != nil {
				_ = f.Close()
				return err
			}
			_ = f.Close()
		}
	}
}
