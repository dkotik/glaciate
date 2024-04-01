package gopar3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/dkotik/gopar3/telomeres"
	"github.com/klauspost/reedsolomon"
	"golang.org/x/sync/errgroup"
)

// Scatter acts the same as [Inflate], but outputs each shard
// as its own file. Recovery is the same, as long as the quorum
// of files is available.
func Scatter(
	ctx context.Context,
	destination string,
	source string,
	withOptions ...Option,
) (err error) {
	options, err := newOptions(withOptions...)
	if err != nil {
		return err
	}

	f, err := os.Stat(destination)
	if err != nil {
		return err
	}
	if !f.IsDir() {
		return errors.New("destination must be a directory")
	}
	f, err = os.Stat(source)
	if err != nil {
		return err
	}
	if f.IsDir() {
		return errors.New("cannot scatter a directory")
	}
	r, err := os.Open(source)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, r.Close())
	}()

	var (
		l = &BatchLoader{
			Quorum:    int(options.QuorumShards),
			Shards:    int(options.QuorumShards + options.RedundantShards),
			ShardSize: options.ShardSize,
		}
	)
	rs, err := reedsolomon.New(
		l.Quorum, l.Shards-l.Quorum,
		reedsolomon.WithAutoGoroutines(options.ShardSize),
	)
	if err != nil {
		return err
	}

	tag, err := NewTag(ctx, r, options.QuorumShards)
	if err != nil {
		return err
	}
	if _, err = r.Seek(0, io.SeekStart); err != nil {
		return err
	}

	wg, ctx := errgroup.WithContext(ctx)
	wg.SetLimit(min(runtime.NumCPU(), 4))
	batches := make(chan [][]byte, 4)
	wg.Go(func() (err error) {
		defer close(batches)
		var batch [][]byte
		for {
			batch, _, err = l.Load(r)
			if err != nil {
				// panic(fmt.Sprintf("%+v", batch))
				if err == io.EOF {
					return nil
				}
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case batches <- batch:
			}
		}
	})

	batchesWithParity := make(chan [][]byte, 4)
	wg.Go(func() (err error) {
		defer close(batchesWithParity)
		for batch := range batches {
			if err = rs.Reconstruct(batch); err != nil {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case batchesWithParity <- batch:
			}
		}
		return nil
	})

	ext := filepath.Ext(source)
	base := strings.TrimSuffix(filepath.Base(source), ext)
	tagger := NewSynchronousTagger(NewSequentialTagger(tag, options.QuorumShards+options.RedundantShards))
	for _ = range runtime.NumCPU() {
		// the loop will block while earlier wg tasks run
		// and will max out to NumCPU as soon they are finished
		wg.Go(func() (err error) {
			for batch := range batchesWithParity {
				for _, shard := range batch {
					to := filepath.Join(
						destination,
						fmt.Sprintf(`%s%x-%d-%d%s.gopar3`,
							base, tag.SourceCRC,
							tagger.Batch(),
							tagger.Shard(),
							ext),
					)
					if err = writeIndividualShard(
						to, shard, tagger, options.Telomeres,
					); err != nil {
						return err
					}
				}
			}
			return nil
		})
	}
	// tagger.Next()
	// panic(tagger.Shard())
	return wg.Wait()
}

func writeIndividualShard(destination string, shard []byte, t Tagger, telomereBytes int) (err error) {
	// defer fmt.Println("wrote:", err, destination)
	var w io.WriteCloser
	f, err := os.Stat(destination)
	if errors.Is(err, os.ErrNotExist) {
		w, err = os.Create(destination)
		if err != nil {
			return err
		}
		defer w.Close() // TODO: check err
	} else if err == nil && f.IsDir() {
		return fmt.Errorf("shard destination is a directory: %s", destination)
	} else {
		return err
	}

	wtlm, err := telomeres.NewEncoder(w, telomereBytes)
	if err != nil {
		return err
	}
	shardWriter, err := NewWriter(wtlm, t)
	if err != nil {
		return err
	}
	_, err = shardWriter.Write(shard)
	return err
}
