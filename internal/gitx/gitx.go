package gitx

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

type Repo struct {
	Dir string
}

func Open(dir string) *Repo {
	return &Repo{Dir: dir}
}

func (r *Repo) run(ctx context.Context, extraEnv []string, args ...string) (string, error) {
	out, err := r.output(ctx, extraEnv, args...)
	return strings.TrimSpace(string(out)), err
}

// output returns stdout byte for byte.
func (r *Repo) output(ctx context.Context, extraEnv []string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = r.Dir
	if len(extraEnv) > 0 {
		cmd.Env = append(os.Environ(), extraEnv...)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}

func (r *Repo) HeadSHA(ctx context.Context) (string, error) {
	return r.run(ctx, nil, "rev-parse", "HEAD")
}

func (r *Repo) BranchName(ctx context.Context) string {
	b, err := r.run(ctx, nil, "rev-parse", "--abbrev-ref", "HEAD")
	if err != nil || b == "" {
		return "detached"
	}
	return b
}

func (r *Repo) IsDirty(ctx context.Context) (bool, error) {
	out, err := r.run(ctx, nil, "status", "--porcelain")
	if err != nil {
		return false, err
	}
	return out != "", nil
}

func (r *Repo) FetchMainline(ctx context.Context, remote, mainline string) error {
	_, err := r.run(ctx, nil, "fetch", "--quiet", remote, mainline)
	return err
}

func (r *Repo) MainlineSHA(ctx context.Context, remote, mainline string) (string, error) {
	return r.run(ctx, nil, "rev-parse", remote+"/"+mainline)
}

func (r *Repo) IsAncestor(ctx context.Context, ancestor, descendant string) (bool, error) {
	cmd := exec.CommandContext(ctx, "git", "merge-base", "--is-ancestor", ancestor, descendant)
	cmd.Dir = r.Dir
	err := cmd.Run()
	if err == nil {
		return true, nil
	}
	if exitErr, ok := err.(*exec.ExitError); ok && exitErr.ExitCode() == 1 {
		return false, nil
	}
	return false, fmt.Errorf("git merge-base --is-ancestor %s %s: %w", ancestor, descendant, err)
}

// EnsureCommit makes sha available, fetching ref when it is missing: a clone
// brings no hidden refs. It creates no local ref.
func (r *Repo) EnsureCommit(ctx context.Context, remote, ref, sha string) error {
	if sha == "" {
		return fmt.Errorf("no commit recorded")
	}
	if _, err := r.run(ctx, nil, "cat-file", "-e", sha+"^{commit}"); err == nil {
		return nil
	}
	if ref == "" {
		return fmt.Errorf("commit %s is missing and has no ref", sha)
	}
	if _, err := r.run(ctx, nil, "fetch", "--quiet", "--no-tags", "--no-write-fetch-head", remote, ref); err != nil {
		return err
	}
	_, err := r.run(ctx, nil, "cat-file", "-e", sha+"^{commit}")
	return err
}

// ForkPoint returns the newest commit on mainline's first-parent line that rev
// contains. Unlike the merge base, it does not move when a merge commit lands rev.
func (r *Repo) ForkPoint(ctx context.Context, mainline, rev string) (string, error) {
	out, err := r.run(ctx, nil, "rev-list", "--first-parent", mainline, "^"+rev)
	if err != nil {
		return "", err
	}
	if out == "" {
		return r.run(ctx, nil, "rev-parse", mainline+"^{commit}")
	}
	newer := strings.Split(out, "\n")
	fork, err := r.run(ctx, nil, "rev-parse", "--verify", newer[len(newer)-1]+"^1")
	if err != nil {
		return "", r.noHistory(ctx, err)
	}
	return fork, nil
}

func (r *Repo) MergeBase(ctx context.Context, a, b string) (string, error) {
	out, err := r.run(ctx, nil, "merge-base", a, b)
	if err != nil {
		return "", r.noHistory(ctx, err)
	}
	return out, nil
}

func (r *Repo) noHistory(ctx context.Context, err error) error {
	if out, e := r.run(ctx, nil, "rev-parse", "--is-shallow-repository"); e == nil && out == "true" {
		return fmt.Errorf("this clone is shallow and has no common commit; fetch the full history: %w", err)
	}
	return err
}

// MergeAddsNothing reports whether ours already has every change from base to
// theirs. The arguments are blob IDs. Binary files and conflicts are errors.
func (r *Repo) MergeAddsNothing(ctx context.Context, ours, base, theirs string) (bool, error) {
	dir, err := os.MkdirTemp("", "yuba-merge-*")
	if err != nil {
		return false, err
	}
	defer os.RemoveAll(dir)
	args := []string{"merge-file", "-p"}
	var content []byte
	for i, id := range []string{ours, base, theirs} {
		blob, err := r.output(ctx, nil, "cat-file", "blob", id)
		if err != nil {
			return false, err
		}
		if i == 0 {
			content = blob
		}
		file := filepath.Join(dir, fmt.Sprint(i))
		if err := os.WriteFile(file, blob, 0o600); err != nil {
			return false, err
		}
		args = append(args, file)
	}
	merged, err := r.output(ctx, nil, args...)
	var exit *exec.ExitError
	if errors.As(err, &exit) && exit.ExitCode() < 128 {
		return false, errors.New("merge conflict") // The exit code counts them.
	}
	return bytes.Equal(merged, content), err
}

func (r *Repo) RemoteHasCommit(ctx context.Context, remote, sha string) bool {
	out, err := r.run(ctx, nil, "branch", "-r", "--contains", sha)
	if err != nil {
		return false
	}
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), remote+"/") {
			return true
		}
	}
	return false
}

// DiffFilesBetween returns repo-relative files changed between baseSHA and headSHA.
// Returns an error if either commit is not present in the local git object store.
func (r *Repo) DiffFilesBetween(ctx context.Context, baseSHA, headSHA string) ([]string, error) {
	if baseSHA == "" || headSHA == "" {
		return nil, fmt.Errorf("empty commit sha")
	}
	out, err := r.run(ctx, nil, "diff", "--name-only", baseSHA+".."+headSHA)
	if err != nil {
		return nil, err
	}
	if out == "" {
		return nil, nil
	}
	var res []string
	for _, f := range strings.Split(out, "\n") {
		if f = strings.TrimSpace(f); f != "" {
			res = append(res, f)
		}
	}
	return res, nil
}

// ChangedFiles returns repo-relative files modified between baseSHA and the current working tree
// (including untracked non-ignored files). A failure is never reported as "no changes".
func (r *Repo) ChangedFiles(ctx context.Context, baseSHA string) ([]string, error) {
	seen := map[string]bool{}
	list := func(args ...string) error {
		out, err := r.run(ctx, nil, args...)
		if err != nil {
			return fmt.Errorf("list changed files: %w", err)
		}
		for _, f := range strings.Split(out, "\n") {
			if f = strings.TrimSpace(f); f != "" {
				seen[f] = true
			}
		}
		return nil
	}
	if baseSHA != "" {
		if err := list("diff", "--name-only", baseSHA, "--"); err != nil {
			return nil, err
		}
	}
	if err := list("ls-files", "--others", "--exclude-standard"); err != nil {
		return nil, err
	}
	res := make([]string, 0, len(seen))
	for f := range seen {
		res = append(res, f)
	}
	return res, nil
}

// TreeIDForPaths returns a git tree hash representing the repo state at rev.
func (r *Repo) TreeID(ctx context.Context, rev string) (string, error) {
	return r.run(ctx, nil, "rev-parse", rev+"^{tree}")
}

// SnapshotResult holds the commit and tree ID created in a temporary index (never mutating HEAD or .git/index).
type SnapshotResult struct {
	CommitSHA string
	TreeID    string
	BaseSHA   string
}

// CreateWorktreeSnapshot captures tracked + untracked-non-ignored working tree state using
// a temporary GIT_INDEX_FILE, guaranteeing bundle == snapshot tree without touching the user's index.
// If scanCmd is non-empty (e.g. [gitleaks, protect, --staged, --redact]), it runs with that temporary index.
func (r *Repo) CreateWorktreeSnapshot(ctx context.Context, message string, scanCmd []string) (*SnapshotResult, error) {
	baseSHA, err := r.HeadSHA(ctx)
	if err != nil {
		return nil, err
	}
	tmpDir, err := os.MkdirTemp("", "yuba-idx-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpDir)

	tmpIdx := filepath.Join(tmpDir, "index")
	env := []string{"GIT_INDEX_FILE=" + tmpIdx}

	// Seed temp index from HEAD, then stage all tracked + untracked non-ignored files.
	if _, err := r.run(ctx, env, "read-tree", baseSHA); err != nil {
		return nil, err
	}
	if _, err := r.run(ctx, env, "add", "-A"); err != nil {
		return nil, err
	}

	if len(scanCmd) > 0 {
		cmd := exec.CommandContext(ctx, scanCmd[0], scanCmd[1:]...)
		cmd.Dir = r.Dir
		cmd.Env = append(os.Environ(), env...)
		if out, err := cmd.CombinedOutput(); err != nil {
			return nil, fmt.Errorf("secret scan failed (aborting snapshot): %w\n%s", err, strings.TrimSpace(string(out)))
		}
	}

	treeID, err := r.run(ctx, env, "write-tree")
	if err != nil {
		return nil, err
	}
	commitEnv := append([]string{}, env...)
	if os.Getenv("GIT_AUTHOR_NAME") == "" {
		if n, _ := r.run(ctx, nil, "config", "user.name"); n == "" {
			commitEnv = append(commitEnv, "GIT_AUTHOR_NAME=yuba", "GIT_COMMITTER_NAME=yuba")
		}
	}
	if os.Getenv("GIT_AUTHOR_EMAIL") == "" {
		if e, _ := r.run(ctx, nil, "config", "user.email"); e == "" {
			commitEnv = append(commitEnv, "GIT_AUTHOR_EMAIL=yuba@local", "GIT_COMMITTER_EMAIL=yuba@local")
		}
	}
	commitSHA, err := r.run(ctx, commitEnv, "commit-tree", treeID, "-p", baseSHA, "-m", message)
	if err != nil {
		return nil, err
	}
	return &SnapshotResult{
		CommitSHA: commitSHA,
		TreeID:    treeID,
		BaseSHA:   baseSHA,
	}, nil
}

// PushWIPRef force-pushes commitSHA strictly to refs/yuba/wip/<stack> on the configured canonical remote.
func (r *Repo) PushWIPRef(ctx context.Context, remote, ref string, commitSHA string) error {
	_, err := r.run(ctx, nil, "push", "--force", remote, fmt.Sprintf("%s:%s", commitSHA, ref))
	return err
}

// DeleteRemoteRef removes a remote WIP ref cleanly.
func (r *Repo) DeleteRemoteRef(ctx context.Context, remote, ref string) error {
	_, err := r.run(ctx, nil, "push", remote, ":"+ref)
	return err
}

// FetchWIPRef explicitly fetches a non-branch ref (since default origin fetchspecs only track refs/heads/*).
func (r *Repo) FetchWIPRef(ctx context.Context, remote, ref string) (string, error) {
	if _, err := r.run(ctx, nil, "fetch", "--force", remote, fmt.Sprintf("+%s:%s", ref, ref)); err != nil {
		return "", err
	}
	return r.run(ctx, nil, "rev-parse", ref)
}

// ArchiveCommit writes a deterministic tar archive of commitSHA (bundle == snapshot tree).
func (r *Repo) ArchiveCommit(ctx context.Context, commitSHA string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "git", "archive", "--format=tar", commitSHA)
	cmd.Dir = r.Dir
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("git archive %s: %w: %s", commitSHA, err, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}

// WithDetachedWorktree checks out rev in a temporary worktree for clean `yuba reconcile` runs.
func (r *Repo) WithDetachedWorktree(ctx context.Context, rev string, fn func(wtDir string) error) error {
	tmpDir, err := os.MkdirTemp("", "yuba-reconcile-*")
	if err != nil {
		return err
	}
	defer func() {
		_, _ = r.run(context.Background(), nil, "worktree", "remove", "--force", tmpDir)
		_ = os.RemoveAll(tmpDir)
	}()
	if _, err := r.run(ctx, nil, "worktree", "add", "--detach", tmpDir, rev); err != nil {
		return err
	}
	return fn(tmpDir)
}

// TreeEntry is a tracked file: its mode, object ID and byte-exact path.
type TreeEntry struct {
	Mode, Type, ID, Path string
}

// Regular reports whether the entry is a plain or executable file.
func (e TreeEntry) Regular() bool { return e.Mode == "100644" || e.Mode == "100755" }

func (e TreeEntry) symlink() bool { return e.Mode == "120000" }

// Inputs lists the selected files of rev, and yuba.yml, which every stack depends on.
func (r *Repo) Inputs(ctx context.Context, rev string, matches func(string) bool) ([]TreeEntry, error) {
	if rev == "" {
		return nil, fmt.Errorf("no revision")
	}
	raw, err := r.run(ctx, nil, "ls-tree", "-rz", "--full-tree", rev)
	if err != nil {
		return nil, err
	}
	var entries []TreeEntry
	for _, line := range strings.Split(raw, "\x00") {
		if line == "" {
			continue
		}
		header, path, ok := strings.Cut(line, "\t")
		fields := strings.Fields(header)
		if !ok || len(fields) != 3 {
			return nil, fmt.Errorf("invalid git tree entry")
		}
		if matches(path) || path == "yuba.yml" || path == "yuba.yaml" {
			entries = append(entries, TreeEntry{fields[0], fields[1], fields[2], path})
		}
	}
	return entries, nil
}

// InputDigest binds mode, object id and byte-exact path for each selected
// tracked entry. NUL framing keeps renames, whitespace and deletes unambiguous.
func (r *Repo) InputDigest(ctx context.Context, rev string, matches func(string) bool) (string, error) {
	entries, err := r.Inputs(ctx, rev, matches)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	found := false
	for _, e := range entries {
		if matches(e.Path) {
			// A symlink to another input cannot prove equality of its target.
			if e.symlink() {
				return "", nil
			}
			found = true
		}
		fmt.Fprintf(h, "%s %s %s\t%s\x00", e.Mode, e.Type, e.ID, e.Path)
	}
	if !found {
		return "", nil
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (r *Repo) WorktreeTree(ctx context.Context, baseSHA string) (string, error) {
	tmpDir, err := os.MkdirTemp("", "yuba-idx-*")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmpDir)

	tmpIdx := filepath.Join(tmpDir, "index")
	env := []string{"GIT_INDEX_FILE=" + tmpIdx}

	// Seed temp index from HEAD, then stage all tracked + untracked non-ignored files.
	if _, err := r.run(ctx, env, "read-tree", baseSHA); err != nil {
		return "", err
	}
	if _, err := r.run(ctx, env, "add", "-A"); err != nil {
		return "", err
	}

	return r.run(ctx, env, "write-tree")
}
