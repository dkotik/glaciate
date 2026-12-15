package glaciate

// Interweave treats bs in batch order as a row-major grid with columns columns,
// then rotates column c downward by c positions, wrapping within that column.
// An incomplete final row contributes only its existing cells to each rotation.
// Shards are moved in place without allocations; batch lengths and backing
// arrays are preserved. Interweave panics if columns is not positive.
func Interweave(bs []Batch, columnCount uint8) {
	columns := int(columnCount)
	total := 0
	for _, batch := range bs {
		total += len(batch)
	}
	if total == 0 {
		return
	}
	columns = min(columns, total)

	shardAt := func(index int) *Shard {
		for _, batch := range bs {
			if index < len(batch) {
				return &batch[index]
			}
			index -= len(batch)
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
