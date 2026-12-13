package runner

import (
	"archive/tar"
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/creds"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

// RealExecutor executes real OpenTofu / NixOS / Ansible plans & applies inside `yuba-run@<id>.service`.
type RealExecutor struct {
	MirrorDir  string
	Tracker    *engine.ProcessTracker
	planEncHCL string // ephemeral per-run TF_ENCRYPTION held strictly in RAM
	workDir    string
	cfg        *config.Config
	stack      config.StackConfig
	adapter    engine.Adapter
	store      ledger.Store
	lease      *ledger.Lease
	leaseETag  string
	hbCancel   context.CancelFunc
	startedAt  time.Time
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
		for k, v := range credEnv {
			_ = os.Setenv(k, v)
		}
		store, serr := ledger.NewS3Store(ctx, cfg.Ledger, cfg.RepoID)
		if serr != nil {
			return nil, nil, nil, serr
		}
		e.store = store
		lease, etag, lerr := store.AcquireLease(ctx, req.Stack, req.RunID, req.Actor, cfg.Ledger.ParsedLeaseTTL())
		if lerr != nil {
			return nil, nil, nil, lerr
		}
		e.lease = lease
		e.leaseETag = etag

		hbCtx, hbCancel := context.WithCancel(context.Background())
		e.hbCancel = hbCancel
		go e.heartbeatLease(hbCtx, req.Stack, cfg.Ledger.ParsedLeaseTTL())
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
		e.releaseLease()
		return nil, nil, nil, err
	}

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
	if len(viols) > 0 || req.Mode == engine.ModePlan {
		e.releaseLease()
	}
	return art, sum, viols, nil
}

func (e *RealExecutor) RunApply(ctx context.Context, req *SubmitMsg, art *engine.PlanArtifact, applyCreds *creds.Payload, out io.Writer) (*engine.ApplyResult, error) {
	defer func() {
		e.planEncHCL = ""
		e.releaseLease()
		if e.workDir != "" {
			_ = os.RemoveAll(e.workDir)
		}
	}()

	credEnv, cleanup, err := creds.Materialize(e.workDir, applyCreds)
	if err != nil {
		return nil, err
	}
	defer cleanup()
	if e.planEncHCL != "" && credEnv["TF_ENCRYPTION"] == "" {
		credEnv["TF_ENCRYPTION"] = e.planEncHCL
	}

	if e.store != nil && e.lease != nil {
		_, _, _ = ledger.WriteHeadFenced(ctx, e.store, req.Stack, e.lease.Fence, func(h *ledger.Head) error {
			h.Engine = e.stack.Engine
			h.Intent = &ledger.Intent{
				RunID:     req.RunID,
				Fence:     e.lease.Fence,
				Actor:     req.Actor,
				Mode:      string(req.Mode),
				StartedAt: time.Now().UTC(),
			}
			return nil
		})
	}

	res, applyErr := e.adapter.Apply(ctx, e.stack, art, engine.ApplyOptions{
		WorkDir: e.workDir,
		Env:     credEnv,
		Tracker: e.Tracker,
		Out:     out,
	})

	finishedAt := time.Now().UTC()
	status := "SUCCEEDED"
	errStr := ""
	if applyErr != nil {
		status = "FAILED"
		errStr = applyErr.Error()
	}
	if e.store != nil && e.lease != nil {
		var newStateFP string
		if e.stack.StateKey != "" {
			sb := e.stack.StateBucket
			if sb == "" {
				sb = e.cfg.Ledger.Bucket
			}
			if fp, ferr := e.store.HeadObjectFingerprint(ctx, sb, e.stack.StateKey); ferr == nil {
				newStateFP = fp
			}
		}
		rec := &ledger.RunRecord{
			RunID:         req.RunID,
			RepoID:        e.cfg.RepoID,
			Stack:         req.Stack,
			Engine:        e.stack.Engine,
			EngineVersion: art.EngineVersion,
			Mode:          string(req.Mode),
			Runner:        "remote",
			Actor:         req.Actor,
			Fence:         e.lease.Fence,
			BaseSHA:       req.BaseSHA,
			TreeID:        req.TreeID,
			WIP:           req.WIP,
			Targeted:      art.Targeted,
			PlanSHA256:    art.SHA256,
			Status:        status,
			Error:         errStr,
			StartedAt:     e.startedAt,
			FinishedAt:    finishedAt,
		}
		if res != nil {
			rec.AppliedAddrs = res.AppliedAddrs
			rec.FailedAddrs = res.FailedAddrs
		}
		_ = e.store.PutRunRecord(ctx, req.Stack, rec)
		_, _, headErr := ledger.WriteHeadFenced(ctx, e.store, req.Stack, e.lease.Fence, func(h *ledger.Head) error {
			h.Intent = nil
			h.Engine = e.stack.Engine
			if art.EngineVersion != "" {
				h.EngineVersion = art.EngineVersion
			}
			h.LastRunID = req.RunID
			h.LastAttemptedSHA = req.BaseSHA
			h.LastAppliedBy = &req.Actor
			h.LastAppliedAt = &finishedAt
			if newStateFP != "" {
				h.StateFingerprint = newStateFP
			}
			if art.Targeted {
				h.Targeted = true
			} else if req.Mode == engine.ModeReconcile && applyErr == nil {
				h.Targeted = false
			}
			if applyErr != nil {
				h.RecoveryDebt = fmt.Sprintf("apply failed at %s (run %s)", req.BaseSHA[:min(8, len(req.BaseSHA))], req.RunID)
			} else {
				h.RecoveryDebt = ""
				if !art.Targeted {
					h.LastConvergedSHA = req.BaseSHA
					h.LastAppliedSHA = req.BaseSHA
				} else if h.LastAppliedSHA == "" {
					h.LastAppliedSHA = req.BaseSHA
				}
				if res != nil && res.OutputsSHA256 != "" {
					h.LiveOutputsSHA256 = res.OutputsSHA256
				}
				if !req.WIP {
					if !art.Targeted {
						h.LastMainlineSHA = req.BaseSHA
						if res != nil && res.OutputsSHA256 != "" {
							h.MainlineOutputsSHA256 = res.OutputsSHA256
						}
					}
					if h.WIP != nil && ((h.WIP.Holder.Host == req.Actor.Host && h.WIP.Holder.Worktree == req.Actor.Worktree) || req.Mode == engine.ModeReconcile) {
						h.WIP = nil
					}
				} else {
					wipRef := req.WIPRef
					if wipRef == "" {
						wipRef = e.cfg.Git.WIP.RefPrefix + req.Stack + "/" + req.RunID
					}
					h.WIP = &ledger.WIPLease{
						Holder:      req.Actor,
						SnapshotRef: wipRef,
						SnapshotSHA: req.WIPSnapshotSHA,
						TreeID:      req.TreeID,
						BaseSHA:     req.BaseSHA,
						Touched:     rec.AppliedAddrs,
						Since:       finishedAt,
						ExpiresAt:   finishedAt.Add(e.cfg.Git.WIP.ParsedTTL()),
					}
				}
			}
			for _, addr := range rec.AppliedAddrs {
				h.Resources[addr] = ledger.ResourceProvenance{
					LastSHA:   req.BaseSHA,
					RunID:     req.RunID,
					Action:    string(req.Mode),
					Actor:     req.Actor,
					AppliedAt: finishedAt,
				}
			}
			return nil
		})
		if applyErr == nil && headErr != nil {
			return res, fmt.Errorf("finalize ledger head: %w", headErr)
		}
	}
	return res, applyErr
}

func (e *RealExecutor) heartbeatLease(ctx context.Context, stack string, ttl time.Duration) {
	interval := ttl / 3
	if interval < 10*time.Second {
		interval = 10 * time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if newETag, err := e.store.RenewLease(ctx, stack, e.lease, e.leaseETag, ttl); err == nil {
				e.leaseETag = newETag
			}
		}
	}
}

func (e *RealExecutor) releaseLease() {
	if e.hbCancel != nil {
		e.hbCancel()
	}
	if e.store != nil && e.lease != nil {
		_ = e.store.ReleaseLease(context.Background(), e.lease.Stack, e.lease.Fence)
	}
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
