package engine

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// The host uses sha256sum on the same relative names, in C locale. The
// migration set is immutable in the activated Nix store. Never send SQL or a
// database credential over the delivery protocol.
type gooseBundle struct {
	Digest      string
	First, Last int64
}

var migrationName = regexp.MustCompile(`^([0-9]{3,18})_([a-z][a-z0-9_]*)\.sql$`)

func readGooseBundle(workDir, dir string) (gooseBundle, error) {
	var b gooseBundle
	repo, err := os.OpenRoot(workDir)
	if err != nil {
		return b, err
	}
	defer repo.Close()
	root, err := repo.OpenRoot(dir)
	if err != nil {
		return b, err
	}
	defer root.Close()
	files, err := root.Open("migrations")
	if err != nil {
		return b, err
	}
	names, err := files.Readdirnames(-1)
	files.Close()
	if err != nil {
		return b, err
	}
	slices.Sort(names)
	if len(names) == 0 {
		return b, errors.New("goose requires a baseline and an ordered SQL directory")
	}

	h := sha256.New()
	read := func(name string) ([]byte, error) {
		fi, err := root.Lstat(name)
		if err != nil || !fi.Mode().IsRegular() || fi.Size() == 0 {
			return nil, fmt.Errorf("goose: expected nonempty regular file %s", name)
		}
		data, err := root.ReadFile(name)
		if err == nil {
			fmt.Fprintf(h, "%x  %s\n", sha256.Sum256(data), name)
		}
		return data, err
	}

	var width int
	for i, name := range names {
		m := migrationName.FindStringSubmatch(name)
		if m == nil {
			return b, errors.New("goose expects only NNN_name.sql files in migrations/")
		}
		n, err := strconv.ParseInt(m[1], 10, 64)
		if err != nil || n < 1 || (m[2] == "baseline") != (i == 0) {
			return b, errors.New("goose must start with a single positive NNN_baseline.sql")
		}
		if i == 0 {
			b.First, width = n, len(m[1])
		} else if n != b.Last+1 || len(m[1]) != width {
			return b, errors.New("goose migrations must be contiguous with unique, fixed-width numbers")
		}
		b.Last = n
		data, err := read("migrations/" + name)
		if err != nil {
			return b, err
		}
		// ClickHouse DDL and the goose version record cannot share a
		// transaction. Only reviewed forward, retry-safe statements qualify.
		const header = "-- +goose NO TRANSACTION\n-- +goose Up\n"
		body, ok := bytes.CutPrefix(data, []byte(header))
		if !ok || len(bytes.TrimSpace(body)) == 0 || strings.Contains(strings.ToLower(string(body)), "+goose") {
			return b, fmt.Errorf("goose: %s must be a forward-only NO TRANSACTION migration", name)
		}
	}
	if _, err := read("checks/sample.sql"); err != nil {
		return b, err
	}
	b.Digest = hex.EncodeToString(h.Sum(nil))
	return b, nil
}
