package main

import (
	"strings"
	"testing"
	"time"

	"github.com/shedrachokonofua/yuba/internal/ledger"
)

func TestFormatStatusRow(t *testing.T) {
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
		applied, leaseStr, status, _ := formatStatusRow("k8s-apps", head, lease, "etag-new", false, "", now)
		if applied != "aaaa1111" || leaseStr != "mac-mini/sec/wave2 (#23)" || status != "APPLYING" {
			t.Fatalf("got applied=%q lease=%q status=%q", applied, leaseStr, status)
		}
	})

	t.Run("drift surfaces when no active lease", func(t *testing.T) {
		head := &ledger.Head{
			LastMainlineSHA:  "aaaa11112222",
			LastAppliedSHA:   "aaaa11112222",
			StateFingerprint: "etag-old",
		}
		_, _, status, _ := formatStatusRow("k8s-apps", head, nil, "etag-new", false, "", now)
		if !strings.Contains(status, "DRIFT") {
			t.Fatalf("status=%q, want DRIFT warning", status)
		}
	})

	t.Run("merged commit shows awaiting converge instead of unmerged", func(t *testing.T) {
		head := &ledger.Head{
			LastMainlineSHA: "aaaa11112222",
			LastAppliedSHA:  "bbbb33334444",
			LastAppliedBy:   &ledger.Actor{Host: "mbp", Worktree: "otel-fleet"},
		}
		applied, _, status, _ := formatStatusRow("core", head, nil, "", true, "", now)
		if applied != "bbbb3333 (mbp/otel-fleet)" || status != "merged · awaiting converge" {
			t.Fatalf("got applied=%q status=%q", applied, status)
		}
	})

	t.Run("unmerged branch apply shows branch-wip", func(t *testing.T) {
		head := &ledger.Head{
			LastMainlineSHA: "aaaa11112222",
			LastAppliedSHA:  "bbbb33334444",
			LastAppliedBy:   &ledger.Actor{Host: "mac-mini", Worktree: "sec/wave2"},
		}
		_, _, status, _ := formatStatusRow("identity", head, nil, "", false, "", now)
		if status != "branch-wip (unmerged)" {
			t.Fatalf("status=%q", status)
		}
	})

	t.Run("expired WIP escalates clearly", func(t *testing.T) {
		head := &ledger.Head{
			LastMainlineSHA: "aaaa11112222",
			LastAppliedSHA:  "cccc55556666",
			WIP: &ledger.WIPLease{
				Holder:    ledger.Actor{Host: "mbp", Worktree: "otel-fleet"},
				Since:     now.Add(-26 * time.Hour),
				ExpiresAt: now.Add(-2 * time.Hour),
			},
		}
		_, _, status, why := formatStatusRow("k8s-platform", head, nil, "", false, "", now)
		if !strings.HasPrefix(status, "WIP EXPIRED") || !strings.Contains(why, "yuba wip renew") {
			t.Fatalf("got status=%q why=%q", status, why)
		}
	})

	t.Run("recovery debt surfaces as FAILED", func(t *testing.T) {
		head := &ledger.Head{
			LastMainlineSHA: "aaaa11112222",
			RecoveryDebt:    "apply failed at dddd7777 (run r_1234)",
		}
		_, _, status, _ := formatStatusRow("k8s-apps", head, nil, "", false, "", now)
		if !strings.HasPrefix(status, "FAILED") {
			t.Fatalf("status=%q", status)
		}
	})

	t.Run("downstream deferred by upstream divergent outputs", func(t *testing.T) {
		head := &ledger.Head{
			LastMainlineSHA: "aaaa11112222",
			LastAppliedSHA:  "aaaa11112222",
		}
		_, _, status, _ := formatStatusRow("k8s-apps", head, nil, "", false, "k8s-platform", now)
		if status != "deferred by k8s-platform (outputs diverged)" {
			t.Fatalf("status=%q", status)
		}
	})
}
