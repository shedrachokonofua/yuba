package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/shedrachokonofua/yuba/internal/config"
)

func TestPlanRedactionAndGatePolicy(t *testing.T) {
	// Simulated `tofu show -json` containing plaintext secrets in before/after.
	raw := `{
		"resource_changes": [
			{
				"address": "helm_release.api",
				"type": "helm_release",
				"change": {
					"actions": ["update"],
					"before": {"values": ["TOP_SECRET_OLD_PASSWORD"]},
					"after":  {"values": ["TOP_SECRET_NEW_PASSWORD"]}
				}
			},
			{
				"address": "terraform_data.trigger",
				"type": "terraform_data",
				"change": { "actions": ["delete", "create"] }
			},
			{
				"address": "kubernetes_persistent_volume_claim.db",
				"type": "kubernetes_persistent_volume_claim",
				"change": { "actions": ["delete", "create"] }
			},
			{
				"address": "module.runner.proxmox_vm.host",
				"type": "proxmox_vm",
				"change": { "actions": ["update"] }
			}
		]
	}`

	sum, err := ParseTofuPlanJSON([]byte(raw))
	if err != nil {
		t.Fatalf("ParseTofuPlanJSON: %v", err)
	}

	// Verify ZERO secrets leak into marshaled RedactedSummary!
	b, _ := json.Marshal(sum)
	if strings.Contains(string(b), "TOP_SECRET") {
		t.Fatalf("SECRET LEAKED into PlanSummary: %s", string(b))
	}
	if sum.Change != 2 || sum.Replace != 2 || !sum.HasStructural {
		t.Fatalf("unexpected counts: %+v", sum)
	}

	// Evaluate patch gate on remote runner:
	// - terraform_data replace allowed via AllowReplace
	// - pvc replace blocked by patch mode
	// - module.runner.* blocked by ProtectGlobs on remote runner
	viols := EvaluateGate(sum, GatePolicy{
		Mode:         ModePatch,
		Remote:       true,
		AllowReplace: map[string]bool{"terraform_data": true},
		ProtectGlobs: []string{"module.runner.*"},
	})
	if len(viols) != 2 {
		t.Fatalf("expected 2 violations (pvc replace + protected runner), got %d: %+v", len(viols), viols)
	}
}

func TestParseTofuApplyJSONPartialFailure(t *testing.T) {
	stream := strings.Join([]string{
		`{"type":"apply_complete","hook":{"resource":{"addr":"helm_release.a"}}}`,
		`{"type":"apply_complete","hook":{"resource":{"addr":"helm_release.b"}}}`,
		`{"type":"apply_errored","hook":{"resource":{"addr":"helm_release.c"}}}`,
	}, "\n")

	applied, failed := ParseTofuApplyJSON(strings.NewReader(stream))
	if len(applied) != 2 || len(failed) != 1 || failed[0] != "helm_release.c" {
		t.Fatalf("unexpected partial result: applied=%v failed=%v", applied, failed)
	}
}

func TestFastPlanSchemaMismatchFallsBackToFullPlanAndSurfacesStderr(t *testing.T) {
	binDir := t.TempDir()
	workDir := t.TempDir()
	stackDir := filepath.Join(workDir, "stack")
	if err := os.MkdirAll(stackDir, 0o755); err != nil {
		t.Fatal(err)
	}

	// Fake tofu binary reproducing OpenTofu's schema version mismatch on targeted `show -json`.
	fakeTofu := `#!/bin/sh
set -eu
cmd="$1"; shift
case "$cmd" in
  init)
    mkdir -p .terraform
    echo "$@" > .terraform/init-args.txt
    ;;
  version)
    echo '{"terraform_version":"1.11.0"}'
    ;;
  plan)
    out=""
    targeted="0"
    for arg in "$@"; do
      case "$arg" in
        -out=*) out="${arg#-out=}" ;;
        -target-file=*) targeted="1" ;;
      esac
    done
    if [ "$targeted" = "1" ]; then
      echo "TARGETED_PLAN" > "$out"
    else
      echo "FULL_PLAN" > "$out"
    fi
    ;;
  show)
    plan=""
    for arg in "$@"; do plan="$arg"; done
    content="$(cat "$plan")"
    if [ "$content" = "TARGETED_PLAN" ]; then
      if [ "${FAKE_SHOW_MODE:-mismatch}" = "mismatch" ]; then
        echo "Failed to marshal plan to json: error marshaling prior state: schema version 0 for kestra_flow.crowdsec_home_ip_sync in state does not match version 1 from the provider" >&2
        exit 1
      else
        echo "synthetic fatal show error: corrupt binary" >&2
        exit 1
      fi
    fi
    echo '{"resource_changes":[{"address":"kestra_flow.router_drift_check","type":"kestra_flow","change":{"actions":["update"]}}]}'
    ;;
esac
`
	if err := os.WriteFile(filepath.Join(binDir, "tofu"), []byte(fakeTofu), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	adp := &TofuAdapter{}
	st := config.StackConfig{
		Engine: "tofu",
		Dir:    "stack",
		BackendConfig: map[string]string{
			"bucket": "test-bucket",
			"key":    "stack.tfstate",
		},
	}

	// Case 1: Untargeted schema mismatch on targeted plan -> graceful fallback to full plan.
	var outBuf bytes.Buffer
	art, sum, err := adp.Plan(context.Background(), st, PlanOptions{
		WorkDir: workDir,
		Fast:    true,
		Mode:    ModePlan,
		Out:     &outBuf,
	})
	if err != nil {
		t.Fatalf("expected graceful fallback to full plan, got error: %v", err)
	}
	initArgsRaw, err := os.ReadFile(filepath.Join(stackDir, ".terraform", "init-args.txt"))
	if err != nil {
		t.Fatalf("expected auto tofu init to run: %v", err)
	}
	if !strings.Contains(string(initArgsRaw), "-backend-config=bucket=test-bucket -backend-config=key=stack.tfstate") {
		t.Fatalf("unexpected auto-init args: %q", string(initArgsRaw))
	}
	if art.Targeted {
		t.Fatalf("expected art.Targeted=false after fallback, got true")
	}
	if len(sum.Changes) != 1 || sum.Changes[0].Address != "kestra_flow.router_drift_check" {
		t.Fatalf("unexpected summary after fallback: %+v", sum)
	}
	if !strings.Contains(outBuf.String(), "falling back to full plan") {
		t.Fatalf("expected fallback warning in output, got: %s", outBuf.String())
	}

	// Case 2: Non-schema show -json error MUST surface exact tofu stderr.
	t.Setenv("FAKE_SHOW_MODE", "fatal")
	_, _, err = adp.Plan(context.Background(), st, PlanOptions{
		WorkDir: workDir,
		Fast:    true,
		Mode:    ModePlan,
		Out:     &bytes.Buffer{},
	})
	if err == nil || !strings.Contains(err.Error(), "synthetic fatal show error: corrupt binary") {
		t.Fatalf("expected surfaced tofu stderr in error, got: %v", err)
	}
}

func TestEphemeralPlanEncryptionEnv(t *testing.T) {
	hcl1, err := EphemeralPlanEncryptionEnv()
	if err != nil {
		t.Fatalf("EphemeralPlanEncryptionEnv: %v", err)
	}
	hcl2, err := EphemeralPlanEncryptionEnv()
	if err != nil {
		t.Fatalf("EphemeralPlanEncryptionEnv (2nd): %v", err)
	}
	if hcl1 == hcl2 {
		t.Fatalf("expected unique random passphrases per call")
	}
	for _, want := range []string{`key_provider "pbkdf2" "yuba_ephemeral"`, `method "aes_gcm" "yuba_plan"`, `plan {`} {
		if !strings.Contains(hcl1, want) {
			t.Fatalf("expected %q in TF_ENCRYPTION HCL:\n%s", want, hcl1)
		}
	}
	if strings.Contains(hcl1, "state {") {
		t.Fatalf("TF_ENCRYPTION must not override state encryption:\n%s", hcl1)
	}
}
