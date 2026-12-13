package main

import (
	"strings"
	"testing"
	"time"

	"github.com/shedrachokonofua/yuba/internal/ledger"
)

func TestFormatStatusColumns(t *testing.T) {
	now := time.Date(2026, 12, 13, 1, 40, 0, 0, time.UTC)

	t.Run("active lease suppresses false drift alarm", func(t *testing.T) {
		head := &ledger.Head{
			LastMainlineSHA:  "aaaa11112222",
			LastAppliedSHA:   "aaaa11112222",
			StateFingerprint: "etag-old",
		}
		lease := &ledger.Lease{
			Fence:     23,
			Holder:    ledger.Actor{Host: "mac-mini", Worktree: "sec/wave2"},
			ExpiresAt: now.Add(5 * time.Minute),
		}
		applied, leaseStr, wip := formatStatusColumns(head, lease, "etag-new", now)
		if applied != "aaaa1111" {
			t.Fatalf("applied=%q, want aaaa1111", applied)
		}
		if leaseStr != "mac-mini/sec/wave2 (#23)" {
			t.Fatalf("lease=%q", leaseStr)
		}
		if wip != "APPLYING" {
			t.Fatalf("wip=%q, want APPLYING (must suppress DRIFT during active lease)", wip)
		}
	})

	t.Run("drift surfaces when no active lease", func(t *testing.T) {
		head := &ledger.Head{
			LastMainlineSHA:  "aaaa11112222",
			LastAppliedSHA:   "aaaa11112222",
			StateFingerprint: "etag-old",
		}
		_, _, wip := formatStatusColumns(head, nil, "etag-new", now)
		if !strings.Contains(wip, "DRIFT") {
			t.Fatalf("wip=%q, want DRIFT warning", wip)
		}
	})

	t.Run("unmerged branch apply shows actor inline and branch-wip", func(t *testing.T) {
		head := &ledger.Head{
			LastMainlineSHA: "aaaa11112222",
			LastAppliedSHA:  "bbbb33334444",
			LastAppliedBy:   &ledger.Actor{Host: "mac-mini", Worktree: "sec/wave2"},
		}
		applied, leaseStr, wip := formatStatusColumns(head, nil, "", now)
		if applied != "bbbb3333 (mac-mini/sec/wave2)" {
			t.Fatalf("applied=%q, want inline actor", applied)
		}
		if leaseStr != "-" {
			t.Fatalf("lease=%q, want -", leaseStr)
		}
		if wip != "branch-wip (unmerged)" {
			t.Fatalf("wip=%q, want branch-wip (unmerged)", wip)
		}
	})

	t.Run("explicit WIP shows holder and age", func(t *testing.T) {
		head := &ledger.Head{
			LastMainlineSHA: "aaaa11112222",
			LastAppliedSHA:  "cccc55556666",
			LastAppliedBy:   &ledger.Actor{Host: "mbp", Worktree: "otel-fleet"},
			WIP: &ledger.WIPLease{
				Holder: ledger.Actor{Host: "mbp", Worktree: "otel-fleet"},
				Since:  now.Add(-4 * time.Minute),
			},
		}
		applied, _, wip := formatStatusColumns(head, nil, "", now)
		if applied != "cccc5555 (mbp/otel-fleet)" {
			t.Fatalf("applied=%q", applied)
		}
		if wip != "WIP mbp/otel-fleet (4m0s)" {
			t.Fatalf("wip=%q", wip)
		}
	})
}
