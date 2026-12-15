package glaciate

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestSplit(t *testing.T) {
	source := filepath.Join("testdata", "loremipsum.txt")
	destination := filepath.Join(t.TempDir())
	// destination := filepath.Join("testdata", "split")
	t.Log("destination:", destination)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
	defer cancel()
	err := Split(
		ctx,
		destination,
		source,
		WithShardSize(64),
		WithRedundantShards(3),
		// WithShardSize(1),
	)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("restore the original", newRestorationTest(source, destination))
}
