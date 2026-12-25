package orchestrator

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/engine"
	"github.com/shedrachokonofua/yuba/internal/execution"
	"github.com/shedrachokonofua/yuba/internal/ledger"
	"github.com/shedrachokonofua/yuba/internal/runner"
)

// One synchronous recorder per invocation. Only allowlisted metadata crosses
// this boundary. Never serialize options, errors, plan values or command output.
type fields map[string]any
type observation struct {
	Trace  string    `json:"trace_id"`
	ID     string    `json:"span_id"`
	Parent string    `json:"parent_span_id,omitempty"`
	Name   string    `json:"event"`
	Start  time.Time `json:"started_at"`
	End    time.Time `json:"finished_at"`
	Data   fields    `json:"attributes"`
}
type recorder struct {
	path, endpoint string
	records        []observation
}
type activity struct {
	*recorder
	observation
}
type activityKey struct{}

func current(ctx context.Context) *activity { a, _ := ctx.Value(activityKey{}).(*activity); return a }
func randomHex(n int) string                { b := make([]byte, n); rand.Read(b); return hex.EncodeToString(b) }
func start(ctx context.Context, name string, data fields) (context.Context, *activity) {
	parent := current(ctx)
	a := &activity{observation: observation{Name: name, Start: time.Now().UTC(), Data: fields{}}}
	if parent == nil {
		a.recorder = &recorder{path: os.Getenv("YUBA_AUDIT_FILE"), endpoint: strings.TrimRight(os.Getenv("YUBA_OTLP_ENDPOINT"), "/")}
		a.Trace = randomHex(16)
		a.Data["yuba.version"] = runner.BuildVersion
		for key, env := range map[string]string{"ci.job": "CI_JOB_ID", "ci.pipeline": "CI_PIPELINE_ID", "ci.user": "GITLAB_USER_LOGIN", "ci.source": "CI_PIPELINE_SOURCE"} {
			if v := os.Getenv(env); v != "" {
				a.Data[key] = v
			}
		}
	} else {
		a.recorder = parent.recorder
		a.Trace = parent.Trace
		a.Parent = parent.ID
		maps.Copy(a.Data, parent.Data)
	}
	a.ID = randomHex(8)
	maps.Copy(a.Data, data)
	return context.WithValue(ctx, activityKey{}, a), a
}
func (a *activity) set(k string, v any) {
	if a != nil {
		a.Data[k] = v
	}
}
func (a *activity) plan(s *engine.PlanSummary, violations int) {
	if a == nil || s == nil {
		return
	}
	maps.Copy(a.Data, fields{"add": s.Add, "change": s.Change, "destroy": s.Destroy, "replace": s.Replace, "forget": s.Forget, "unknown": s.Unknown, "outputs": s.HasOutputChanges, "structural": s.HasStructural, "noop": s.IsNoOp(), "violations": violations, "plan_hash": s.PlanSHA256})
}
func (a *activity) finish(err error) {
	if a == nil {
		return
	}
	a.End = time.Now().UTC()
	outcome := errorOutcome(err)
	if err == nil {
		if v, ok := a.Data["outcome"].(string); ok {
			outcome = v
		} else if a.Name == "stack" && a.Data["noop"] == true {
			outcome = "noop"
		}
	}
	if err != nil {
		if a.Data["reason"] == nil {
			reason := failureReason(err)
			if reason == "engine_error" {
				switch a.Name {
				case "plan_credentials", "apply_credentials", "remote_submit", "remote_plan", "remote_apply", "lease_acquire", "lease_wait", "guards":
					reason = a.Name
				}
			}
			a.set("reason", reason)
		}
		if a.Data["outcome"] == "unknown" || a.Data["outcome"] == "partial" {
			outcome = a.Data["outcome"].(string)
		}
	}
	a.Data["outcome"] = outcome
	a.Data["duration_ms"] = a.End.Sub(a.Start).Milliseconds()
	a.records = append(a.records, a.observation)
	if a.path != "" {
		b, _ := json.Marshal(a.observation)
		f, e := os.OpenFile(a.path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
		if e == nil {
			_, e = f.Write(append(b, '\n'))
			if ce := f.Close(); e == nil {
				e = ce
			}
		}
		if e != nil {
			fmt.Fprintln(os.Stderr, "yuba: audit write failed")
		}
	}
	if a.Parent == "" && a.endpoint != "" {
		a.export()
	}
}
func phase(ctx context.Context, name string) func(error) {
	if current(ctx) == nil {
		return func(error) {}
	}
	_, a := start(ctx, name, nil)
	return a.finish
}
func decision(ctx context.Context, stack, result, reason string) {
	if current(ctx) == nil {
		return
	}
	code := "other"
	for _, prefix := range []string{"interrupted apply", "pending audit", "previous targeted run", "not yet in ledger", "active WIP lease", "paused after failed apply", "recovery debt", "upstream", "no converged SHA", "uncommitted changes", "already converged", "cannot diff", "changed since", "no changes since", "failed dependency", "local only"} {
		if strings.HasPrefix(reason, prefix) {
			code = strings.ReplaceAll(strings.ToLower(prefix), " ", "_")
			break
		}
	}
	_, a := start(ctx, "selection", fields{"stack": stack, "reason": code, "outcome": result})
	a.finish(nil)
}

// OTLP/HTTP JSON. Keep identifiers in logs and traces, never metric dimensions.
func attrs(data fields) []fields {
	var out []fields
	for k, v := range data {
		value := fields{"stringValue": fmt.Sprint(v)}
		switch x := v.(type) {
		case int, int64:
			value = fields{"intValue": fmt.Sprint(x)}
		case bool:
			value = fields{"boolValue": x}
		}
		out = append(out, fields{"key": k, "value": value})
	}
	return out
}
func nanos(t time.Time) string { return strconv.FormatInt(t.UnixNano(), 10) }
func (r *recorder) payloads() map[string]fields {
	var logs, spans, counts, durations []fields
	for _, e := range r.records {
		start, end := nanos(e.Start), nanos(e.End)
		attributes := attrs(e.Data)
		name := "yuba." + e.Name
		status := 0
		switch e.Data["outcome"] {
		case "failed", "expired", "timeout", "blocked", "partial", "unknown":
			status = 2
		}
		span := fields{"name": name, "traceId": e.Trace, "spanId": e.ID, "kind": 1, "startTimeUnixNano": start, "endTimeUnixNano": end, "attributes": attributes, "status": fields{"code": status}}
		if e.Parent != "" {
			span["parentSpanId"] = e.Parent
		}
		spans = append(spans, span)
		logs = append(logs, fields{"timeUnixNano": end, "traceId": e.Trace, "spanId": e.ID, "body": fields{"stringValue": name}, "attributes": attributes})
		labels := fields{"event": e.Name}
		for _, k := range []string{"repo", "stack", "mode", "runner", "outcome", "reason", "actor_kind"} {
			if v, ok := e.Data[k]; ok {
				labels[k] = v
			}
		}
		dim := attrs(labels)
		counts = append(counts, fields{"attributes": dim, "startTimeUnixNano": start, "timeUnixNano": end, "asInt": "1"})
		durations = append(durations, fields{"attributes": dim, "timeUnixNano": end, "asDouble": e.End.Sub(e.Start).Seconds()})
	}
	metrics := []fields{
		{"name": "yuba.events", "unit": "{event}", "sum": fields{"aggregationTemporality": 1, "isMonotonic": true, "dataPoints": counts}},
		{"name": "yuba.duration", "unit": "s", "gauge": fields{"dataPoints": durations}},
	}
	wrap := func(group, items string, values []fields) fields {
		return fields{"resource" + group: []fields{{"resource": fields{"attributes": attrs(fields{"service.name": "yuba"})}, "scope" + group: []fields{{"scope": fields{"name": "yuba"}, items: values}}}}}
	}
	return map[string]fields{"logs": wrap("Logs", "logRecords", logs), "traces": wrap("Spans", "spans", spans), "metrics": wrap("Metrics", "metrics", metrics)}
}
func (r *recorder) export() {
	client := &http.Client{Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	var wg sync.WaitGroup
	for signal, payload := range r.payloads() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b, _ := json.Marshal(payload)
			res, err := client.Post(r.endpoint+"/v1/"+signal, "application/json", bytes.NewReader(b))
			if err == nil {
				defer res.Body.Close()
				var reply struct {
					Partial map[string]any `json:"partialSuccess"`
				}
				decodeErr := json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&reply)
				if res.StatusCode == 200 && (decodeErr == nil || decodeErr == io.EOF) && len(reply.Partial) == 0 {
					return
				}
			}
			fmt.Fprintln(os.Stderr, "yuba: OTLP export failed or partial:", signal)
		}()
	}
	wg.Wait()
}

// AuditAction records administrative operations without logging flags or arbitrary arguments.
func AuditAction(ctx context.Context, action, repo string, actor ledger.Actor, target string) func(error) {
	_, a := start(ctx, action, fields{"repo": repo, "actor": actor.User, "actor_kind": actor.Kind, "host": actor.Host})
	if strings.HasPrefix(action, "runs.") {
		a.set("run_id", target)
	} else {
		a.set("target_stack", target)
	}
	return a.finish
}

func errorOutcome(err error) string {
	switch {
	case errors.Is(err, ErrWIPExpired):
		return "expired"
	case errors.Is(err, ErrWIPDeferred), errors.Is(err, ErrUpstreamDeferred), errors.Is(err, engine.ErrPreflightBlocked):
		return "deferred"
	case errors.Is(err, ErrWIPBlocked):
		return "blocked"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case err != nil:
		return "failed"
	default:
		return "success"
	}
}

func failureReason(err error) string {
	if errors.Is(err, ErrWIPBlocked) || errors.Is(err, ErrWIPDeferred) || errors.Is(err, ErrWIPExpired) {
		return "wip_lease"
	}
	if errors.Is(err, ErrUpstreamDeferred) {
		return "upstream_deferred"
	}
	if errors.Is(err, config.ErrUnmatchedFiles) {
		return "unmatched_files"
	}
	return execution.Reason(err)
}
