package orchestrator

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/shedrachokonofua/yuba/internal/execution"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

// Keep DAG order, including skipped selections and unvisited stacks after a
// hard stop. A client disconnect says nothing about the final runner outcome.
func (a *activity) outcomes(targets []string) []ledger.StackOutcome {
	var rows []ledger.StackOutcome
	index := map[string]int{}
	ensure := func(name string) *ledger.StackOutcome {
		i, ok := index[name]
		if !ok {
			i = len(rows)
			index[name] = i
			rows = append(rows, ledger.StackOutcome{Stack: name, Outcome: "not_started"})
		}
		return &rows[i]
	}
	for _, e := range a.records {
		if e.Name != "selection" {
			continue
		}
		name, _ := e.Data["stack"].(string)
		row := ensure(name)
		if e.Data["outcome"] != "selected" {
			row.Outcome, _ = e.Data["outcome"].(string)
			row.Reason, _ = e.Data["reason"].(string)
		}
	}
	for _, name := range targets {
		ensure(name)
	}
	for _, e := range a.records {
		if e.Name != "stack" {
			continue
		}
		name, _ := e.Data["stack"].(string)
		row := ensure(name)
		row.Outcome, _ = e.Data["outcome"].(string)
		row.Reason, _ = e.Data["reason"].(string)
		row.RunID, _ = e.Data["run_id"].(string)
		row.DurationMS = e.End.Sub(e.Start).Milliseconds()
	}
	return rows
}

func (o *Orchestrator) recordInvocation(ctx context.Context, a *activity, targets []string, actor ledger.Actor, opts Options, result error) error {
	rows := a.outcomes(targets)
	if len(rows) == 0 && result == nil {
		return nil
	}
	sha, _ := a.Data["sha"].(string)
	rec := &ledger.RunRecord{RunID: a.Trace, InvocationID: a.Trace, Stack: ledger.InvocationLog, RepoID: o.Cfg.RepoID,
		Mode: string(opts.Mode), BaseSHA: sha, Actor: actor, CIJob: os.Getenv("CI_JOB_ID"), CIPipeline: os.Getenv("CI_PIPELINE_ID"),
		StartedAt: a.Start, FinishedAt: time.Now().UTC(), Stacks: rows}
	// Use the same outcome rules as the trace, including WIP exit semantics.
	rec.Status = "SUCCEEDED"
	rec.Outcome = "success"
	if result != nil {
		rec.Status = "FAILED"
		rec.Outcome = errorOutcome(result)
		rec.Reason = failureReason(result)
		for _, row := range rows {
			if row.Outcome == "applied" || row.Outcome == "partial" {
				rec.Outcome = "partial"
				a.set("outcome", "partial")
				break
			}
		}
	} else if v, ok := a.Data["outcome"].(string); ok {
		rec.Outcome = v
	}
	fmt.Fprintf(opts.Out, "yuba invocation %s · %s\n", a.Trace, rec.Outcome)
	if result != nil {
		for _, r := range rows {
			fmt.Fprintf(opts.Out, "  %s  %s  %s  %s\n", r.Stack, r.Outcome, r.Reason, r.RunID)
		}
		fmt.Fprintln(opts.Out, "Inspect outstanding runs before retrying. Use yuba plan --changed to re-evaluate current state.")
	}
	// Client cancellation should still permit a bounded final audit write.
	audit, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := o.Store.PutRunRecord(audit, ledger.InvocationLog, rec); err != nil {
		a.set("reason", "invocation_audit")
		// Audit failure must never be translated into a soft WIP exit.
		return fmt.Errorf("%w: invocation %s: %w (original result: %v)", execution.ErrAudit, a.Trace, err, result)
	}
	return result
}
