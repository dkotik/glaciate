package glaciate

// Interweave treats encoded shards in bs, in batch order, as a row-major grid
// with columnCount columns, then rotates column c downward by c positions.
// An incomplete final row contributes only its existing cells to each rotation.
// Whole ShardLength-byte records, including their tags, move in place without
// allocations; batch lengths and backing arrays are preserved.
// Interweave panics if columnCount is zero or a batch contains an incomplete shard.
func Interweave(bs [][]byte, columnCount uint8) {
	columns := int(columnCount)
	total := 0
	for _, batch := range bs {
		if len(batch)%ShardLength != 0 {
			panic("interweave batch length must be a multiple of the encoded shard length")
		}
		total += len(batch) / ShardLength
	}
	if total == 0 {
		return
	}
	columns = min(columns, total)

	shardAt := func(index int) *[ShardLength]byte {
		for _, batch := range bs {
			count := len(batch) / ShardLength
			if index < count {
				start := index * ShardLength
				return (*[ShardLength]byte)(batch[start : start+ShardLength])
			}
			index -= count
		}
		panic("interweave shard index out of range")
	}

	for column := range columns {
		height := (total-1-column)/columns + 1
		shift := column % height
		if shift == 0 {
			continue
		}

		// Each rotation consists of gcd(height, shift) disjoint cycles.
		cycles, remainder := height, shift
		for remainder != 0 {
			cycles, remainder = remainder, cycles%remainder
		}
		for start := range cycles {
			row := start
			carried := *shardAt(row*columns + column)
			for {
				row = (row + shift) % height
				destination := shardAt(row*columns + column)
				*destination, carried = carried, *destination
				if row == start {
					break
				}
			}
		}
	}
}
