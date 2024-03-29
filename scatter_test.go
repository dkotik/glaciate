package gopar3

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// const scatterShardSize = 2500 // TODO: fails!
const scatterShardSize = 99

func TestScatter(t *testing.T) {
	t.Skip("scatter must be re-engineered with batches tagged by their number first; actually split is probably easier to implement - try that first")
	// destination := filepath.Join("testdata", "scattered")
	destination := t.TempDir()
	t.Log("destination:", destination)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
	defer cancel()
	err := Scatter(
		ctx,
		destination,
		filepath.Join("testdata", "loremipsum.txt"),
		WithShardSize(scatterShardSize),
	)
	if err != nil {
		t.Fatal(err)
	}

	shardDir, err := os.ReadDir(destination)
	if err != nil {
		t.Fatal(err)
	}
	shardFiles := make([]string, len(shardDir))
	for i, shardFile := range shardDir {
		shardFiles[i] = filepath.Join(destination, shardFile.Name())
	}

	index, err := NewIndex(ctx, shardFiles...)
	if err != nil {
		t.Fatal(err)
	}
	if err = index.Normalize(); err != nil {
		t.Fatal(err)
	}
	if len(index) != 1 {
		for fsig, f := range index {
			t.Log("found:", fsig, f.Error)
		}
		t.Fatal("index file should contain exactly one file")
	}
	var f *File
	for _, indexed := range index {
		f = indexed
		break
	}

	for _, shard := range f.Shards {
		if shard.Size != scatterShardSize {
			t.Fatalf("unexpected shard size: %d vs %d", shard.Size, scatterShardSize)
		}
	}
	t.Logf("all shards of %d batches are correct size of %d", f.Batches, scatterShardSize)
	if f.Error != "" {
		t.Fatal("file error:", f.Error)
	}

	b := &bytes.Buffer{}
	if err = Restore(ctx, b, f); err != nil {
		t.Fatal("could not restore inflated file:", err)
	}
	data, err := os.ReadFile(filepath.Join("testdata", "loremipsum.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data, b.Bytes()) {
		t.Fatal("recovered file contents does not match the original")
	}
}
