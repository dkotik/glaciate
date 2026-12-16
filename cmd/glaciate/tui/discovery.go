package tui

import (
	"context"
	"fmt"
	"io/fs"
	"path/filepath"
)

// Discover visits inputs in order and directory entries in lexical order. It
// skips symlinks and nonregular files, deduplicates cleaned absolute paths, and
// reports individual path errors without abandoning other inputs. Cancellation
// stops discovery and is included once in the returned errors. No payloads are read.
func Discover(ctx context.Context, paths []string) ([]Source, []error) {
	var sources []Source
	var failures []error
	seen := make(map[string]struct{})
	for _, path := range paths {
		if err := ctx.Err(); err != nil {
			return sources, append(failures, err)
		}
		absolute, err := filepath.Abs(path)
		if err != nil {
			failures = append(failures, fmt.Errorf("resolve source %q: %w", path, err))
			continue
		}
		if _, ok := seen[absolute]; ok {
			continue
		}
		err = filepath.WalkDir(absolute, func(path string, entry fs.DirEntry, walkErr error) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if walkErr != nil {
				// A directory read error can be reported after its initial visit.
				seen[path] = struct{}{}
				failures = append(failures, fmt.Errorf("discover %q: %w", path, walkErr))
				return nil
			}
			if _, ok := seen[path]; ok {
				if entry.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
			seen[path] = struct{}{}
			if entry.Type()&fs.ModeSymlink != 0 || entry.IsDir() {
				return nil
			}
			info, err := entry.Info()
			if err != nil {
				failures = append(failures, fmt.Errorf("stat discovered source %q: %w", path, err))
				return nil
			}
			if info.Mode().IsRegular() {
				sources = append(sources, Source{Path: path, Size: info.Size(), ModTime: info.ModTime(), info: info})
			}
			return nil
		})
		if err != nil {
			failures = append(failures, err)
			if ctx.Err() != nil {
				return sources, failures
			}
		}
	}
	if err := ctx.Err(); err != nil {
		failures = append(failures, err)
	}
	return sources, failures
}
