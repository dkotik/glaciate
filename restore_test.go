package glaciate

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func newRestorationTest(
	sourceFile string,
	destination string,
) func(*testing.T) {
	return func(t *testing.T) {
		t.Helper()

		shardFiles := make([]string, 0)
		dir, err := os.ReadDir(destination)
		if err != nil {
			t.Fatal("unable to read destination directory:", err)
		}
		for _, f := range dir {
			shardFiles = append(
				shardFiles,
				filepath.Join(destination, f.Name()),
			)
		}

		ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
		defer cancel()

		index, err := NewIndex(ctx, shardFiles...)
		if err != nil {
			t.Fatal(err)
		}
		if err = index.Normalize(); err != nil {
			t.Fatal(err)
		}
		if len(index) != 1 {
			t.Fatal("index file should contain exactly one file")
		}
		var f *File
		for _, indexed := range index {
			f = indexed
			for _, shard := range f.Shards {
				t.Log("found shard:", shard.Tag)
			}
			break
		}
		b := &bytes.Buffer{}
		if err = Restore(ctx, b, f); err != nil {
			t.Fatal("could not restore inflated file:", err)
		}

		data, err := os.ReadFile(sourceFile)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(data, b.Bytes()) {
			t.Fatal("recovered file contents does not match the original")
		}
	}
}
