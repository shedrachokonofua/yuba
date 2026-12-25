package orchestrator

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/shedrachokonofua/yuba/internal/config"
	"github.com/shedrachokonofua/yuba/internal/gitx"
	"github.com/shedrachokonofua/yuba/internal/ledger"
)

const wipRef = "refs/yuba/wip/runs/app/r_1"

// wipRepo has a stack applied from main, and a snapshot of work on top of it.
type wipRepo struct {
	t       *testing.T
	dir     string
	applied string
	lease   *ledger.WIPLease
	stack   config.StackConfig
}

func newWIPRepo(t *testing.T) *wipRepo {
	r := &wipRepo{t: t, dir: t.TempDir(), stack: config.StackConfig{Dir: "app", Engine: "tofu", Watch: []string{"app/**"}}}
	r.git("init", "-q", "-b", "main")
	r.write("app/a", "1\n2\n3\n4\n5\n6\n7\n8\n9\n")
	r.write("app/b", "one\n")
	r.write("other", "x\n")
	r.applied = r.commit("base")
	return r
}

func (r *wipRepo) git(args ...string) string { r.t.Helper(); return gitCmd(r.t, r.dir, args...) }

func (r *wipRepo) write(file, content string) {
	r.t.Helper()
	p := filepath.Join(r.dir, file)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		r.t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		r.t.Fatal(err)
	}
}

func (r *wipRepo) commit(msg string) string {
	r.t.Helper()
	r.git("add", "-A")
	r.git("commit", "-q", "-m", msg)
	return r.git("rev-parse", "HEAD")
}

// snapshot leases the worktree as it is, then returns to a clean main.
func (r *wipRepo) snapshot() {
	r.t.Helper()
	snap, err := gitx.Open(r.dir).CreateWorktreeSnapshot(context.Background(), "wip", nil)
	if err != nil {
		r.t.Fatal(err)
	}
	r.lease = &ledger.WIPLease{SnapshotRef: wipRef, SnapshotSHA: snap.CommitSHA, TreeID: snap.TreeID, BaseSHA: snap.BaseSHA}
	r.lease.InputDigest = r.orchestrator(r.dir).digest(context.Background(), "app", snap.CommitSHA)
	r.git("update-ref", wipRef, snap.CommitSHA)
	r.git("reset", "-q", "--hard")
	r.git("clean", "-qfd")
	r.git("checkout", "-q", "main")
}

func (r *wipRepo) orchestrator(dir string) *Orchestrator {
	cfg := &config.Config{Stacks: map[string]config.StackConfig{"app": r.stack}}
	cfg.Git.Remote = "origin"
	return &Orchestrator{Repo: gitx.Open(dir), Cfg: cfg}
}

func (r *wipRepo) resolvedIn(dir, main, head string) (bool, string) {
	return r.orchestrator(dir).WIPResolvedOnMainline(context.Background(), "app",
		&ledger.Head{WIP: r.lease, LastMainlineSHA: r.applied}, main, head)
}

func (r *wipRepo) want(resolved bool, why string) {
	r.t.Helper()
	main := r.git("rev-parse", "main")
	if got, reason := r.resolvedIn(r.dir, main, main); got != resolved || !strings.Contains(reason, why) {
		r.t.Fatalf("resolved %v (%q), want %v (%q)", got, reason, resolved, why)
	}
}

const (
	changed      = "one!\n2\n3\n4\n5\n6\n7\n8\n9\n"
	changedLater = "one!\n2\n3\n4\n5\n6\n7\n8\nnine!\n"
	onlyLater    = "1\n2\n3\n4\n5\n6\n7\n8\nnine!\n"
	notContained = "does not contain the snapshot's change"
	notMergeable = "cannot be merged"
)

// branchWork commits a change to app/a on a branch and leases it.
func (r *wipRepo) branchWork() {
	r.git("checkout", "-q", "-b", "work")
	r.write("app/a", changed)
	r.commit("work")
	r.snapshot()
}

func TestWIPResolvesWhenMainlineMovedOnAfterItLanded(t *testing.T) {
	land := map[string]func(*wipRepo){
		"merge commit":   func(r *wipRepo) { r.git("merge", "-q", "--no-ff", "-m", "land", "work") },
		"fast-forward":   func(r *wipRepo) { r.git("merge", "-q", "--ff-only", "work") },
		"another commit": func(r *wipRepo) { r.git("cherry-pick", "work"); r.git("commit", "-q", "--amend", "-m", "squashed") },
	}
	for name, landed := range land {
		t.Run(name, func(t *testing.T) {
			r := newWIPRepo(t)
			r.branchWork()
			landed(r)
			r.want(true, "")
			r.write("app/a", changedLater)
			r.write("app/b", "two\n")
			r.commit("another change to the stack")
			r.want(true, "")

			r.write("app/a", onlyLater)
			r.commit("revert the work")
			r.want(false, notContained)
		})
	}
}

func TestWIPStaysWhileItsChangeIsNotOnMainline(t *testing.T) {
	r := newWIPRepo(t)
	r.branchWork()
	r.want(false, notContained)
	r.write("app/a", onlyLater)
	r.commit("another change")
	r.want(false, notContained)
	r.write("app/a", "uno\n2\n3\n4\n5\n6\n7\n8\n9\n")
	r.commit("the same line, differently")
	r.want(false, "merge conflict")
}

func TestWIPStaysWhenOnlyAPartLanded(t *testing.T) {
	r := newWIPRepo(t)
	r.git("checkout", "-q", "-b", "work")
	r.write("app/a", changed)
	r.commit("work")
	r.write("app/b", "uncommitted\n")
	r.write("app/new", "untracked\n")
	r.snapshot()
	r.git("merge", "-q", "--no-ff", "-m", "land", "work")
	r.want(false, notContained)
	r.write("app/b", "uncommitted\n")
	r.commit("the rest, without the new file")
	r.want(false, "app/new")
	r.write("app/new", "untracked\n")
	r.write("app/c", "more\n")
	r.commit("all of it, and more")
	r.want(true, "")
}

// A first part that was pushed straight to main and taken back is still missing,
// although the merge base already contains it.
func TestWIPStaysWhenAFastForwardedPartWasReverted(t *testing.T) {
	r := newWIPRepo(t)
	r.git("checkout", "-q", "-b", "work")
	r.write("app/a", changed)
	r.commit("work")
	r.write("app/b", "uncommitted\n")
	r.snapshot()
	r.git("merge", "-q", "--ff-only", "work")
	r.git("revert", "--no-edit", "HEAD")
	r.write("app/b", "uncommitted\n")
	r.commit("the rest")
	r.want(false, notContained)
}

// Only applies of the stack itself move its last mainline commit, so that is
// usually older than the fork. What changed elsewhere since must not matter.
func TestWIPIgnoresOtherPathsSinceTheLastApply(t *testing.T) {
	r := newWIPRepo(t)
	r.write("other", "y\n")
	r.commit("not in the stack")
	r.branchWork()
	r.git("merge", "-q", "--no-ff", "-m", "land", "work")
	r.write("other", "z\n")
	r.write("app/b", "two\n")
	r.commit("another change")
	r.want(true, "")
}

func TestWIPDeletionsAndMovesAreChanges(t *testing.T) {
	r := newWIPRepo(t)
	r.git("checkout", "-q", "-b", "work")
	r.git("rm", "-q", "app/b")
	r.snapshot()
	r.write("app/c", "more\n")
	r.commit("another change")
	r.want(false, notMergeable)
	r.git("rm", "-q", "app/b")
	r.commit("deleted here too")
	r.want(true, "")

	// The changed file left the stack, without the change.
	r = newWIPRepo(t)
	r.branchWork()
	r.git("mv", "app/a", "moved")
	r.commit("move")
	r.want(false, notMergeable)

	// The same with the snapshot's own move out of the stack, to a name git quotes.
	r = newWIPRepo(t)
	r.git("checkout", "-q", "-b", "work")
	r.git("mv", "app/a", "möved")
	r.commit("move")
	r.snapshot()
	r.git("merge", "-q", "--ff-only", "work")
	r.git("revert", "--no-edit", "HEAD")
	r.want(false, notMergeable)
}

func TestWIPIgnoresConflictsOutsideTheStack(t *testing.T) {
	r := newWIPRepo(t)
	r.git("checkout", "-q", "-b", "work")
	r.write("app/a", changed)
	r.write("other", "work\n")
	r.snapshot()
	r.write("app/a", changedLater)
	r.write("other", "main\n")
	r.commit("land the stack's part")
	r.want(true, "")
}

func TestWIPIncludesTheConfig(t *testing.T) {
	r := newWIPRepo(t)
	r.write("yuba.yml", "a: 1\n")
	r.applied = r.commit("config")
	r.git("checkout", "-q", "-b", "work")
	r.write("yuba.yml", "a: 2\n")
	r.commit("config work")
	r.write("app/a", changed)
	r.snapshot()
	r.write("app/a", changed)
	r.write("app/b", "two\n")
	r.commit("without the config")
	r.want(false, "yuba.yml")

	r.git("reset", "-q", "--hard", r.applied)
	r.git("merge", "-q", "--ff-only", "work")
	r.git("revert", "--no-edit", "HEAD")
	r.write("app/a", changed)
	r.commit("the config was taken back")
	r.want(false, "yuba.yml")
}

func TestWIPNeedsRegularTextFiles(t *testing.T) {
	r := newWIPRepo(t)
	r.write("app/bin", "a\x00\n1\n2\n3\n4\n5\n")
	r.applied = r.commit("binary")
	r.git("checkout", "-q", "-b", "work")
	r.write("app/bin", "b\x00\n1\n2\n3\n4\n5\n")
	r.snapshot()
	r.write("app/bin", "b\x00\n1\n2\n3\n4\n6\n")
	r.commit("landed, then changed again")
	r.want(false, "binary")
	r.write("app/bin", "b\x00\n1\n2\n3\n4\n5\n")
	r.write("app/b", "two\n")
	r.commit("the same binary")
	r.want(true, "")

	r = newWIPRepo(t)
	r.git("checkout", "-q", "-b", "work")
	r.write("app/a", changed)
	if err := os.Chmod(filepath.Join(r.dir, "app/a"), 0o755); err != nil {
		t.Fatal(err)
	}
	r.snapshot()
	r.write("app/a", changed)
	r.write("app/b", "two\n")
	r.commit("the content without the mode")
	r.want(false, notMergeable)

	// What a link points to may be outside the stack, and changed.
	r = newWIPRepo(t)
	if err := os.Symlink("../other", filepath.Join(r.dir, "app/link")); err != nil {
		t.Fatal(err)
	}
	r.applied = r.commit("link")
	r.git("checkout", "-q", "-b", "work")
	r.write("app/a", changed)
	r.write("other", "work\n")
	r.snapshot()
	r.write("app/a", changed)
	r.commit("without the link's target")
	r.want(false, "cannot be compared")
}

func TestWIPIgnoresMergeAttributes(t *testing.T) {
	r := newWIPRepo(t)
	r.git("checkout", "-q", "-b", "work")
	r.write("app/a", "2\n3\n4\n5\n6\n7\n8\n9\n")
	r.snapshot()
	r.write("app/a", "one\n2\n3\n4\n5\n6\n7\n8\n9\n")
	r.write(".gitattributes", "* merge=union\n")
	r.commit("the line stays, and union merges would hide it")
	r.want(false, "merge conflict")
}

func TestWIPNeedsBothRevisions(t *testing.T) {
	r := newWIPRepo(t)
	r.branchWork()
	without := r.git("rev-parse", "main")
	r.git("merge", "-q", "--no-ff", "-m", "land", "work")
	r.write("app/b", "two\n")
	with := r.commit("another change")
	if ok, _ := r.resolvedIn(r.dir, with, without); ok {
		t.Fatal("HEAD lacks the change")
	}
	if ok, _ := r.resolvedIn(r.dir, without, with); ok {
		t.Fatal("main lacks the change")
	}
}

func TestWIPStaysWithoutProof(t *testing.T) {
	r := newWIPRepo(t)
	r.branchWork()
	r.git("merge", "-q", "--no-ff", "-m", "land", "work")
	r.write("app/b", "two\n")
	r.commit("another change")
	r.want(true, "")

	applied, sha := r.applied, r.lease.SnapshotSHA
	r.applied = ""
	r.want(false, "no mainline apply")
	r.applied = r.git("rev-parse", "main") // Repaired: what was live before is unknown.
	r.want(true, "")                       // The merge commit still shows the fork.
	r.applied = strings.Repeat("1", 40)
	r.want(false, "left mainline")
	r.applied = applied

	r.lease.SnapshotSHA = strings.Repeat("1", 40)
	r.want(false, "cannot read the snapshot")
	r.lease.SnapshotSHA = ""
	r.want(false, "cannot read the snapshot")
	r.lease.SnapshotSHA = sha

	r.stack.Inputs = []config.InputRepo{{}}
	r.want(false, "inputs from other repositories")
}

func TestWIPInACIClone(t *testing.T) {
	r := newWIPRepo(t)
	r.branchWork()
	r.git("merge", "-q", "--no-ff", "-m", "land", "work")
	r.git("branch", "-q", "-D", "work")
	r.write("app/b", "two\n")
	main := r.commit("another change")

	clone := func(args ...string) string {
		dir := filepath.Join(t.TempDir(), "ci")
		r.git(append(append([]string{"clone", "-q"}, args...), "file://"+r.dir, dir)...)
		return dir
	}
	full := clone()
	if ok, why := r.resolvedIn(full, main, main); !ok {
		t.Fatalf("a full clone fetches the snapshot: %s", why)
	}
	if refs := gitCmd(t, full, "for-each-ref", "refs/yuba"); refs != "" {
		t.Fatalf("the check left refs: %s", refs)
	}
	if ok, why := r.resolvedIn(clone("--depth=1"), main, main); ok || !strings.Contains(why, "shallow") {
		t.Fatalf("shallow clone: %v %q", ok, why)
	}
}
