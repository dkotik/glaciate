package tui

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func readerTestDiscoveryTree(t *testing.T) map[string]string {
	t.Helper()
	dir := t.TempDir()
	root := filepath.Join(dir, "tree")
	nested := filepath.Join(root, "b")
	if err := os.MkdirAll(nested, 0o700); err != nil {
		t.Fatal(err)
	}
	paths := map[string]string{
		"root":         root,
		"cleanRoot":    root + string(os.PathSeparator) + ".",
		"nested":       nested,
		"a":            filepath.Join(root, "a.glaciate"),
		"nestedA":      filepath.Join(nested, "a.part"),
		"emptyFile":    filepath.Join(nested, "z.empty"),
		"z":            filepath.Join(root, "z.glaciate"),
		"emptyDir":     filepath.Join(root, "empty"),
		"fileLink":     filepath.Join(root, "c-file-link"),
		"dirLink":      filepath.Join(root, "d-dir-link"),
		"brokenLink":   filepath.Join(root, "f-broken-link"),
		"hardLink":     filepath.Join(dir, "hard-link"),
		"missing":      filepath.Join(dir, "missing"),
		"cleanMissing": filepath.Join(dir, "missing") + string(os.PathSeparator) + ".",
		"missing2":     filepath.Join(dir, "missing2"),
	}
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	paths["relativeRoot"], err = filepath.Rel(cwd, root)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(paths["emptyDir"], 0o700); err != nil {
		t.Fatal(err)
	}
	for _, file := range []struct {
		name string
		size int
	}{
		{name: "a", size: 4096},
		{name: "nestedA", size: 17},
		{name: "emptyFile"},
		{name: "z", size: 8192},
	} {
		writeReaderTestFile(t, paths[file.name], readerTestData(t, file.size))
	}
	for _, link := range []struct {
		path   string
		target string
	}{
		{path: paths["fileLink"], target: paths["a"]},
		{path: paths["dirLink"], target: nested},
		{path: paths["brokenLink"], target: paths["missing"]},
		{path: filepath.Join(nested, "loop"), target: root},
	} {
		if err := os.Symlink(link.target, link.path); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Link(paths["a"], paths["hardLink"]); err != nil {
		t.Fatal(err)
	}
	return paths
}

func TestDiscover(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		paths   []string
		want    []string
		missing []string
		cancel  bool
	}{
		{name: "no inputs"},
		{name: "recursive lexical order", paths: []string{"root"}, want: []string{"a", "nestedA", "emptyFile", "z"}},
		{name: "explicit input order", paths: []string{"z", "a"}, want: []string{"z", "a"}},
		{name: "deduplicate file and overlapping roots", paths: []string{"a", "root", "a", "cleanRoot", "nestedA", "relativeRoot"}, want: []string{"a", "nestedA", "emptyFile", "z"}},
		{name: "nested directory first", paths: []string{"nested", "root"}, want: []string{"nestedA", "emptyFile", "a", "z"}},
		{name: "parent directory first", paths: []string{"root", "nested"}, want: []string{"a", "nestedA", "emptyFile", "z"}},
		{name: "clean absolute and relative paths", paths: []string{"relativeRoot", "cleanRoot"}, want: []string{"a", "nestedA", "emptyFile", "z"}},
		{name: "all symlink kinds skipped", paths: []string{"fileLink", "dirLink", "brokenLink"}},
		{name: "empty directory", paths: []string{"emptyDir"}},
		{name: "distinct hard link paths retained", paths: []string{"a", "hardLink"}, want: []string{"a", "hardLink"}},
		{name: "per path errors continue in order", paths: []string{"missing", "z", "missing2", "a"}, want: []string{"z", "a"}, missing: []string{"missing", "missing2"}},
		{name: "deduplicate failing paths", paths: []string{"missing", "cleanMissing", "missing"}, missing: []string{"missing"}},
		{name: "cancelled before filesystem access", paths: []string{"root", "missing"}, cancel: true},
		{name: "cancelled empty input", cancel: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			fixture := readerTestDiscoveryTree(t)
			var paths []string
			for _, key := range tt.paths {
				paths = append(paths, fixture[key])
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tt.cancel {
				cancel()
			}
			sources, failures := Discover(ctx, paths)
			var gotPaths, wantPaths []string
			for _, source := range sources {
				gotPaths = append(gotPaths, source.Path)
				if !filepath.IsAbs(source.Path) || filepath.Clean(source.Path) != source.Path || source.Size < 0 || source.Size > maxReaderTestSize {
					t.Errorf("invalid source metadata: %+v", source)
				}
				info, err := os.Stat(source.Path)
				if err != nil {
					t.Fatal(err)
				}
				if !info.Mode().IsRegular() || info.Size() != source.Size || !info.ModTime().Equal(source.ModTime) || source.info == nil || !os.SameFile(source.info, info) {
					t.Errorf("source metadata differs from file: %+v", source)
				}
			}
			for _, key := range tt.want {
				wantPaths = append(wantPaths, fixture[key])
			}
			if !slices.Equal(gotPaths, wantPaths) {
				t.Errorf("source paths = %q, want %q", gotPaths, wantPaths)
			}
			if tt.cancel {
				if len(failures) != 1 || !errors.Is(failures[0], context.Canceled) {
					t.Errorf("cancellation errors = %v, want one context cancellation", failures)
				}
				return
			}
			if len(failures) != len(tt.missing) {
				t.Fatalf("errors = %v, want %d path errors", failures, len(tt.missing))
			}
			for i, key := range tt.missing {
				var pathErr *os.PathError
				if !errors.Is(failures[i], os.ErrNotExist) || !errors.As(failures[i], &pathErr) || pathErr.Path != fixture[key] {
					t.Errorf("error %d = %v, want missing path %q", i, failures[i], fixture[key])
				}
			}
		})
	}
}
