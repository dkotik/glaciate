package gopar3

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestInflate(t *testing.T) {
	destination := filepath.Join(t.TempDir(), "loremipsum.txt.gopar3")
	t.Log("destination:", destination)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
	defer cancel()
	err := Inflate(
		ctx,
		destination,
		filepath.Join("testdata", "loremipsum.txt"),
		WithShardSize(64),
		// WithShardSize(1),
	)
	if err != nil {
		t.Fatal(err)
	}

	index, err := NewIndex(ctx, destination)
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
		break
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
