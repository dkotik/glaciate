package glaciate

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestInflate(t *testing.T) {
	source := filepath.Join("testdata", "loremipsum.txt")
	destination := t.TempDir()
	t.Log("destination:", destination)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*3)
	defer cancel()
	err := Inflate(
		ctx,
		filepath.Join(destination, "loremipsum.txt.gla"),
		source,
		WithShardSize(64),
		// WithShardSize(1),
	)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("restore the original", newRestorationTest(source, destination))
}
