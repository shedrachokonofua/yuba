package engine

import (
	"encoding/json"
	"strings"
	"testing"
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
