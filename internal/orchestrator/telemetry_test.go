package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/shedrachokonofua/yuba/internal/engine"
)

func TestTelemetry(t *testing.T) {
	received := make(chan string, 3)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if !json.Valid(b) || strings.Contains(string(b), "PRIVATE") {
			t.Error("invalid or unsafe telemetry")
		}
		if r.URL.Path == "/v1/metrics" && (strings.Contains(string(b), "job-123") || strings.Contains(string(b), "r_123")) {
			t.Error("unbounded metric label")
		}
		received <- r.URL.Path
		w.Write([]byte("{}"))
	}))
	defer server.Close()
	file := filepath.Join(t.TempDir(), "events")
	t.Setenv("YUBA_AUDIT_FILE", file)
	t.Setenv("YUBA_OTLP_ENDPOINT", server.URL)
	t.Setenv("CI_JOB_ID", "job-123")
	ctx, root := start(context.Background(), "invocation", fields{"mode": "patch"})
	decision(ctx, "apps", "selected", "recovery debt: PRIVATE")
	ctx, stack := start(ctx, "stack", fields{"stack": "apps", "run_id": "r_123"})
	phase(ctx, "plan")(nil)
	stack.plan(&engine.PlanSummary{StructuralWhy: []string{"PRIVATE"}}, 0)
	stack.finish(nil)
	_, deferred := start(ctx, "guards", nil)
	deferred.finish(ErrWIPDeferred)
	root.finish(errors.New("PRIVATE"))
	if len(received) != 3 {
		t.Fatal("missing signal")
	}
	paths := map[string]bool{}
	for range 3 {
		paths[<-received] = true
	}
	if !paths["/v1/logs"] || !paths["/v1/metrics"] || !paths["/v1/traces"] {
		t.Error(paths)
	}
	b, err := os.ReadFile(file)
	if err != nil || strings.Contains(string(b), "PRIVATE") {
		t.Fatal("missing or unsafe audit")
	}
	info, _ := os.Stat(file)
	if info.Mode().Perm() != 0600 {
		t.Fatal(info.Mode())
	}
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	if len(lines) != 5 {
		t.Fatal(len(lines))
	}
	for i, want := range []string{"selected", "success", "noop", "deferred", "failed"} {
		var got observation
		if err := json.Unmarshal([]byte(lines[i]), &got); err != nil {
			t.Fatal(err)
		}
		if got.Data["outcome"] != want || got.Trace != root.Trace || got.Data["ci.job"] != "job-123" || got.End.Before(got.Start) {
			t.Fatal(got)
		}
		if i == 1 && got.Parent != stack.ID {
			t.Fatal("broken hierarchy")
		}
	}
}

func TestTelemetryOutputOnlyAndUnavailableCollector(t *testing.T) {
	t.Setenv("YUBA_AUDIT_FILE", filepath.Join(t.TempDir(), "events"))
	t.Setenv("YUBA_OTLP_ENDPOINT", "http://127.0.0.1:0")
	_, a := start(context.Background(), "stack", nil)
	a.plan(&engine.PlanSummary{HasOutputChanges: true}, 0)
	a.finish(nil)
	if a.Data["noop"] != false || a.Data["outcome"] != "success" {
		t.Fatal(a.Data)
	}
}
