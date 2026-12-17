package glaciate

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"slices"
)

const batchDataCapacity = BatchQuorum*ShardDataLength - BatchPrefixLength

func sortShards(shards []Shard) {
	slices.SortFunc(shards, func(a, b Shard) int {
		if order := cmp.Compare(a.BatchSerial, b.BatchSerial); order != 0 {
			return order
		}
		return cmp.Compare(a.ShardSerial, b.ShardSerial)
	})
}

// firstShardBatch returns the end and number of distinct positions in the
// first batch of an already sorted shard slice.
func firstShardBatch(shards []Shard) (end, distinct int) {
	if len(shards) == 0 {
		return 0, 0
	}
	serial := shards[0].BatchSerial
	end, distinct = 1, 1
	for end < len(shards) && shards[end].BatchSerial == serial {
		if shards[end].ShardSerial != shards[end-1].ShardSerial {
			distinct++
		}
		end++
	}
	return end, distinct
}

// decodeBatchPadding reads the padding-plus-one field from a complete shard zero.
func decodeBatchPadding(data []byte) (padding int, final bool, err error) {
	encoded := binary.BigEndian.Uint16(data[ChecksumLength+HashLength : BatchPrefixLength])
	padding = max(0, int(encoded)-1)
	if padding > batchDataCapacity {
		return 0, false, fmt.Errorf("padding %d exceeds data capacity %d", padding, batchDataCapacity)
	}
	return padding, encoded != 0, nil
}
