package glaciate

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

const scatterShardSize = 99

func TestScatter(t *testing.T) {
	// destination := filepath.Join("testdata", "split")
	destination := filepath.Join(t.TempDir())
	source := filepath.Join("testdata", "loremipsum.txt")
	t.Log("destination:", destination)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
	defer cancel()
	err := Scatter(
		ctx,
		destination,
		source,
		WithShardSize(scatterShardSize),
		WithRedundantShards(3),
		// WithShardSize(1),
	)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("restore the original", newRestorationTest(source, destination))
}
