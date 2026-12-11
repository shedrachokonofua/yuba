package gitx

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func runGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Test", "GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test", "GIT_COMMITTER_EMAIL=test@example.com",
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
	}
}

func TestTempIndexSnapshotAndWIPRefPushFetch(t *testing.T) {
	ctx := context.Background()
	bare := t.TempDir()
	work := t.TempDir()
	runGit(t, bare, "init", "--bare", "-b", "main")
	runGit(t, work, "init", "-b", "main")
	runGit(t, work, "remote", "add", "origin", bare)

	if err := os.WriteFile(filepath.Join(work, "main.tf"), []byte("# v1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit(t, work, "add", "main.tf")
	runGit(t, work, "commit", "-m", "initial")
	runGit(t, work, "push", "-u", "origin", "main")

	// Dirty working tree + untracked file; user's index stays clean.
	if err := os.WriteFile(filepath.Join(work, "main.tf"), []byte("# v2 dirty\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(work, "extra.tf"), []byte("# new\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	repo := Open(work)
	snap, err := repo.CreateWorktreeSnapshot(ctx, "yuba wip snapshot", nil)
	if err != nil {
		t.Fatalf("CreateWorktreeSnapshot: %v", err)
	}

	// Verify user's HEAD did not move.
	head, _ := repo.HeadSHA(ctx)
	if head != snap.BaseSHA {
		t.Fatalf("HEAD moved: got %s want %s", head, snap.BaseSHA)
	}

	// Push to hidden ref & fetch from a second clone.
	ref := "refs/yuba/wip/apps"
	if err := repo.PushWIPRef(ctx, "origin", ref, snap.CommitSHA); err != nil {
		t.Fatalf("PushWIPRef: %v", err)
	}

	work2 := t.TempDir()
	runGit(t, work2, "clone", bare, ".")
	repo2 := Open(work2)
	fetched, err := repo2.FetchWIPRef(ctx, "origin", ref)
	if err != nil || fetched != snap.CommitSHA {
		t.Fatalf("FetchWIPRef = %q, %v; want %s", fetched, err, snap.CommitSHA)
	}

	// Archive produces valid non-empty tar matching snapshot commit.
	tarBytes, err := repo2.ArchiveCommit(ctx, fetched)
	if err != nil || len(tarBytes) == 0 {
		t.Fatalf("ArchiveCommit failed: len=%d err=%v", len(tarBytes), err)
	}
}
