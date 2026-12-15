package glaciate

import (
	"errors"
	"fmt"
	"math"
)

type options struct {
	QuorumShards    uint8
	RedundantShards uint8
	ShardSize       int
	Telomeres       int
}

// Option configures the encoder.
type Option func(*options) error

func newOptions(desired ...Option) (o *options, err error) {
	o = &options{}
	for _, option := range append(
		desired,
		withDefaultQuorumShards,
		withDefaultRedundantShards,
		withDefaultShardSize,
		withDefaultTelomeres,
	) {
		if err = option(o); err != nil {
			return nil, fmt.Errorf("cannot initialize encoder: %w", err)
		}
	}
	return o, nil
}

// WithOptions aggregates multiple options into one.
func WithOptions(set ...Option) Option {
	return func(o *options) error {
		for _, option := range set {
			if err := option(o); err != nil {
				return err
			}
		}
		return nil
	}
}

// WithQuorumShards sets the miminal number of shards necessary
// for reconstruction. Defaults to five.
func WithQuorumShards(count uint8) Option {
	return func(o *options) error {
		if count < 1 {
			return errors.New("at least one shard is required for quorum")
		}
		o.QuorumShards = count
		return nil
	}
}

func withDefaultQuorumShards(o *options) error {
	if o.QuorumShards > 0 {
		return nil
	}
	return WithQuorumShards(5)(o)
}

// WithRedundantShards sets the number of shards that can be lost or
// damaged while still being able to recover the data.
// Defaults to 120% of the quorum.
func WithRedundantShards(count uint8) Option {
	return func(o *options) error {
		if count == 0 {
			return errors.New("cannot use 0 redundant shards")
		}
		o.RedundantShards = count
		return nil
	}
}

func withDefaultRedundantShards(o *options) error {
	if o.RedundantShards > 0 {
		return nil
	}
	return WithRedundancy(1.2)(o)
}

// WithRedundancy returns [WithRedundantShards] set to a multiple
// of the number of quorum shards rounded up. For example,
// `1.2` will set the number of redundant shards to 120% of the quorum.
func WithRedundancy(multiple float64) Option {
	return func(o *options) error {
		if o.QuorumShards == 0 {
			return errors.New("quorum shards must be set first")
		}
		if multiple <= 1 {
			return errors.New("redundancy multiple must be great than 1")
		}
		return WithRedundantShards(
			uint8(math.Ceil(float64(o.QuorumShards) * (multiple - 1))),
		)(o)
	}
}

// WithShardSize sets the size of created shards. Smaller shards make
// the output more resilient at small disk space cost and recovery speed.
// Defaults to 4048 bytes.
func WithShardSize(inBytes uint) Option {
	return func(o *options) error {
		if inBytes < 1 {
			return errors.New("cannot encode using zero shard size")
		}
		o.ShardSize = int(inBytes)
		return nil
	}
}

func withDefaultShardSize(o *options) error {
	if o.ShardSize > 0 {
		return nil
	}
	return WithShardSize(4048)(o)
}

// WithTelomeres sets the number of telomere bytes inserted
// between shards. More telomeres is better for data resiliency
// at the expense of disk space per shard. Defaults to 11 bytes.
func WithTelomeres(count int) Option {
	return func(o *options) error {
		o.Telomeres = count
		return nil
	}
}

func withDefaultTelomeres(o *options) error {
	if o.Telomeres > 0 {
		return nil
	}
	return WithTelomeres(11)(o)
}
