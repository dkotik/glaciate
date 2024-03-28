package gopar3

import (
	"bytes"
	"context"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/klauspost/reedsolomon"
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

func TestIdenticalQuorumShardsWithDifferentParity(t *testing.T) {
	quorum := [][]byte{
		[]byte("aaa"),
		[]byte("bbb"),
		[]byte("ccc"),
		[]byte("ddd"),
		[]byte("eee"),
	}

	enc, err := reedsolomon.New(len(quorum), 3)
	if err != nil {
		t.Fatal(err)
	}
	threeMore := append(quorum, nil, nil, nil)
	err = enc.Reconstruct(threeMore)
	if err != nil {
		t.Fatal(err)
	}

	enc, err = reedsolomon.New(len(quorum), 5)
	if err != nil {
		t.Fatal(err)
	}
	fiveMore := append(quorum, nil, nil, nil, nil, nil)
	err = enc.Reconstruct(fiveMore)
	if err != nil {
		t.Fatal(err)
	}

	for i, shard := range threeMore {
		if !bytes.Equal(shard, fiveMore[i]) {
			t.Logf("threeMore: %q", shard)
			t.Logf("fiveMore: %q", fiveMore[i])
			t.Fatal("shards do not match")
		}
	}
}

func TestIfCastagnoliSumAlwaysSame(t *testing.T) {
	crc := crc32.New(castagnoliTable)
	_, err := crc.Write([]byte("a"))
	if err != nil {
		t.Fatal(err)
	}

	sum := crc.Sum32()
	crc.Sum(nil)
	sum2 := crc.Sum32()

	if sum != sum2 {
		t.Fatal("unequal sums")
	}
}
