package main

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

type restoreSplitName struct {
	prefix, suffix string
	count          uint64
}

func parseRestoreSplitName(name string) (restoreSplitName, uint64, bool) {
	// Prefer the rightmost marker: the original filename may itself contain one.
	for end := strings.LastIndexByte(name, '.'); end > 0; {
		start := strings.LastIndexByte(name[:end], '.')
		if start < 0 {
			break
		}
		if part, count, ok := strings.Cut(name[start+1:end], "of"); ok {
			i, partErr := strconv.ParseUint(part, 10, 64)
			n, countErr := strconv.ParseUint(count, 10, 64)
			if partErr == nil && countErr == nil && n > 1 && i > 0 && i <= n {
				return restoreSplitName{prefix: name[:start], suffix: name[end:], count: n}, i, true
			}
		}
		end = start
	}
	return restoreSplitName{}, 0, false
}

type restoreSplitKey struct {
	directory string
	name      restoreSplitName
}

type restoreSplitGroup struct {
	key      restoreSplitKey
	explicit map[uint64]string
}

func resolveRestoreSources(ctx context.Context, args []string) ([]string, error) {
	return resolveShardSources(ctx, args, false)
}

func resolveShardSources(ctx context.Context, args []string, requireAllParts bool) ([]string, error) {
	type source struct {
		path  string
		group *restoreSplitGroup
	}
	order := make([]source, 0, len(args))
	groups := make(map[restoreSplitKey]*restoreSplitGroup)
	for _, path := range args {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		dir, base := filepath.Split(path)
		name, part, split := parseRestoreSplitName(base)
		if !split {
			order = append(order, source{path: path})
			continue
		}
		if dir == "" {
			dir = "."
		}
		dir, err := filepath.EvalSymlinks(dir)
		if err == nil {
			dir, err = filepath.Abs(dir)
		}
		if err != nil {
			return nil, fmt.Errorf("resolve directory for %q: %w", path, err)
		}
		key := restoreSplitKey{directory: dir, name: name}
		group := groups[key]
		if group == nil {
			group = &restoreSplitGroup{key: key, explicit: make(map[uint64]string)}
			groups[key] = group
			order = append(order, source{group: group})
		}
		if previous, exists := group.explicit[part]; exists {
			if filepath.Base(previous) != base {
				return nil, fmt.Errorf("split part %d is specified by both %q and %q", part, previous, path)
			}
			continue
		}
		group.explicit[part] = path
	}

	// Collect explicit paths first so discovery never takes precedence over them.
	paths := make([]string, 0, len(args))
	for _, src := range order {
		if src.group == nil {
			paths = append(paths, src.path)
			continue
		}
		parts, err := src.group.orderedPaths(ctx)
		if err != nil {
			return nil, err
		}
		key := src.group.key
		if requireAllParts && uint64(len(parts)) < key.name.count {
			name := filepath.Join(key.directory, key.name.prefix+key.name.suffix)
			return nil, fmt.Errorf("incomplete split set for %q: found %d of %d parts", name, len(parts), key.name.count)
		}
		paths = append(paths, parts...)
	}
	return paths, ctx.Err()
}

func (g *restoreSplitGroup) orderedPaths(ctx context.Context) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	parts := g.explicit
	if uint64(len(parts)) < g.key.name.count {
		entries, err := os.ReadDir(g.key.directory)
		if err != nil {
			return nil, fmt.Errorf("discover split parts in %q: %w", g.key.directory, err)
		}
		parts = maps.Clone(g.explicit)
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if !entry.Type().IsRegular() {
				continue
			}
			name, part, split := parseRestoreSplitName(entry.Name())
			if !split || name != g.key.name {
				continue
			}
			if _, specified := g.explicit[part]; specified {
				continue
			}
			path := filepath.Join(g.key.directory, entry.Name())
			if previous, exists := parts[part]; exists {
				return nil, fmt.Errorf("multiple files for split part %d: %q and %q; specify the intended file explicitly", part, previous, path)
			}
			parts[part] = path
		}
	}
	paths := make([]string, 0, len(parts))
	for _, part := range slices.Sorted(maps.Keys(parts)) {
		paths = append(paths, parts[part])
	}
	return paths, nil
}
