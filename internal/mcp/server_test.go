package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

func TestMCPReadOnlySurface(t *testing.T) {
	st := ledger.NewMemoryStore()
	now := time.Now().UTC()
	_, _, err := ledger.WriteHeadFenced(context.Background(), st, "apps", 0, func(h *ledger.Head) error {
		h.LastMainlineSHA = "abc1234"
		h.Resources["helm_release.api"] = ledger.ResourceProvenance{
			LastSHA:   "abc1234",
			RunID:     "r_1",
			Action:    "update",
			Actor:     ledger.Actor{User: "alice", Host: "mbp-1", Worktree: "main"},
			AppliedAt: now,
		}
		h.WIP = &ledger.WIPLease{
			Holder: ledger.Actor{Host: "mbp-2", Worktree: "feat"},
			Since:  now,
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	srv := &Server{
		Cfg: &config.Config{
			RepoID: "acme",
			Stacks: map[string]config.StackConfig{"apps": {Engine: "tofu", Dir: "tofu/apps"}},
		},
		Store: st,
	}

	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"yuba_provenance","arguments":{"stack":"apps","address":"helm_release.api"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"yuba_apply","arguments":{}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := srv.Serve(context.Background(), strings.NewReader(input), &out); err != nil {
		t.Fatalf("Serve failed: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 4 {
		t.Fatalf("expected 4 JSON-RPC responses, got %d:\n%s", len(lines), out.String())
	}

	// Verify tools/list exposes ONLY the 4 read-only tools.
	var listResp map[string]any
	_ = json.Unmarshal([]byte(lines[1]), &listResp)
	tools := listResp["result"].(map[string]any)["tools"].([]any)
	if len(tools) != 4 {
		t.Fatalf("expected 4 read-only tools, got %d", len(tools))
	}

	// Verify provenance lookup succeeded.
	if !strings.Contains(lines[2], "mbp-1") {
		t.Fatalf("expected provenance response to include mbp-1, got %s", lines[2])
	}

	// Verify mutating tool is rejected.
	if !strings.Contains(lines[3], "strictly read-only") {
		t.Fatalf("expected read-only rejection for yuba_apply, got %s", lines[3])
	}
}
