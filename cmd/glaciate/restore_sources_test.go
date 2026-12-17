package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestResolveRestoreSources(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		files   []string
		dirs    []string
		links   map[string]string
		args    []string
		want    []string
		wantErr string
	}{
		{
			name: "numeric order with only matching siblings and no duplicate paths",
			files: []string{
				"backup.tar.001of012.gla", "backup.tar.2of12.gla", "backup.tar.10of12.gla",
				"backup.tar.3of13.gla", "backup.tar.4of12.bin", "other.tar.5of12.gla",
				"backup.tar.0of12.gla", "backup.tar.13of12.gla", "elsewhere/backup.tar.3of12.gla",
			},
			args: []string{"backup.tar.10of12.gla", "./backup.tar.10of12.gla", "backup.tar.2of12.gla"},
			want: []string{"backup.tar.001of012.gla", "backup.tar.2of12.gla", "backup.tar.10of12.gla"},
		},
		{
			name:  "rightmost marker before a custom multipart extension",
			files: []string{"name.1of2.2of3.tar.bin", "name.1of2.1of3.tar.bin", "name.2of2.2of3.tar.bin", "name.1of2.3of3.bin"},
			args:  []string{"name.1of2.2of3.tar.bin"},
			want:  []string{"name.1of2.1of3.tar.bin", "name.1of2.2of3.tar.bin"},
		},
		{
			name:  "large declared count only includes actual siblings",
			files: []string{"name.1of18446744073709551615.gla", "name.9223372036854775808of18446744073709551615.gla", "name.2of18446744073709551616.gla"},
			args:  []string{"name.9223372036854775808of18446744073709551615.gla"},
			want:  []string{"name.1of18446744073709551615.gla", "name.9223372036854775808of18446744073709551615.gla"},
		},
		{
			name:  "only add regular siblings",
			files: []string{"backup.1of4.gla", "backup.2of4.gla"},
			dirs:  []string{"backup.3of4.gla"},
			links: map[string]string{"backup.4of4.gla": "backup.2of4.gla"},
			args:  []string{"backup.2of4.gla"},
			want:  []string{"backup.1of4.gla", "backup.2of4.gla"},
		},
		{
			name:  "aliases of a source directory belong to one group",
			files: []string{"pieces/backup.1of3.gla", "pieces/backup.2of3.gla", "pieces/backup.3of3.gla"},
			links: map[string]string{"alias": "pieces"},
			args:  []string{"alias/backup.3of3.gla", "pieces/backup.3of3.gla", "pieces/backup.1of3.gla"},
			want:  []string{"pieces/backup.1of3.gla", "pieces/backup.2of3.gla", "alias/backup.3of3.gla"},
		},
		{
			name:  "keep groups at their first argument and ignore markers in directories",
			files: []string{"box.1of2.dir/plain.gla", "a.1of3.gla", "a.2of3.gla", "b.1of2.bin", "b.2of2.bin"},
			args:  []string{"a.2of3.gla", "box.1of2.dir/plain.gla", "b.2of2.bin", "a.1of3.gla"},
			want:  []string{"a.1of3.gla", "a.2of3.gla", "box.1of2.dir/plain.gla", "b.1of2.bin", "b.2of2.bin"},
		},
		{
			name:  "an explicit path takes precedence over other names for the same part",
			files: []string{"a.1of4.gla", "a.2of4.gla", "a.02of4.gla", "a.4of4.gla"},
			args:  []string{"a.1of4.gla", "a.02of4.gla"},
			want:  []string{"a.1of4.gla", "a.02of4.gla", "a.4of4.gla"},
		},
		{
			name:    "ambiguous discovered part",
			files:   []string{"a.1of4.gla", "a.2of4.gla", "a.02of4.gla"},
			args:    []string{"a.1of4.gla"},
			wantErr: "multiple files for split part 2",
		},
		{
			name:    "ambiguous explicit part",
			files:   []string{"a.2of4.gla", "a.02of4.gla"},
			args:    []string{"a.2of4.gla", "a.02of4.gla"},
			wantErr: "split part 2 is specified by both",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			path := func(name string) string { return dir + string(filepath.Separator) + filepath.FromSlash(name) }
			for _, name := range tt.dirs {
				if err := os.MkdirAll(path(name), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			for _, name := range tt.files {
				file := path(name)
				if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(file, nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			for link, target := range tt.links {
				if err := os.Symlink(path(target), path(link)); err != nil {
					t.Fatal(err)
				}
			}
			args := make([]string, 0, len(tt.args))
			for _, arg := range tt.args {
				args = append(args, path(arg))
			}
			got, err := resolveRestoreSources(t.Context(), args)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("resolveRestoreSources() error = %v, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			want := make([]string, 0, len(tt.want))
			for _, part := range tt.want {
				want = append(want, path(part))
			}
			if !slices.Equal(got, want) {
				t.Errorf("resolveRestoreSources() = %q, want %q", got, want)
			}
		})
	}
}
