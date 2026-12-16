package glaciate

import (
	"bytes"
	"reflect"
	"testing"
)

func TestInterweave(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		input   []string
		columns uint8
		want    []string
	}{
		{name: "nil input", columns: 3},
		{name: "empty batches", input: []string{"", ""}, columns: 3},
		{name: "single shard", input: []string{"A"}, columns: 1, want: []string{"A"}},
		{name: "single column", input: []string{"ABC", "DE"}, columns: 1, want: []string{"A", "B", "C", "D", "E"}},
		{name: "single row", input: []string{"AB", "C"}, columns: 3, want: []string{"ABC"}},
		{name: "more columns than shards", input: []string{"AB", "C"}, columns: 100, want: []string{"ABC"}},
		{name: "square", input: []string{"ABC", "DEF", "GHI"}, columns: 3, want: []string{"AHF", "DBI", "GEC"}},
		{name: "uneven input batches", input: []string{"AB", "CDE", "", "FGHI"}, columns: 3, want: []string{"AHF", "DBI", "GEC"}},
		{name: "tall grid", input: []string{"ABCDEFGHIJKL"}, columns: 3, want: []string{"AKI", "DBL", "GEC", "JHF"}},
		{name: "wide grid wraps shifts", input: []string{"ABCDEF", "GHIJKL"}, columns: 4, want: []string{"AJGD", "EBKH", "IFCL"}},
		{name: "partial final row", input: []string{"ABCDE", "FGH"}, columns: 3, want: []string{"AHC", "DBF", "GE"}},
		{name: "single cell final row", input: []string{"ABCDE"}, columns: 2, want: []string{"AD", "CB", "E"}},
	}
	makeBatches := func(rows []string) [][]byte {
		if rows == nil {
			return nil
		}
		batches := make([][]byte, len(rows))
		for i, row := range rows {
			batches[i] = make([]byte, len(row)*ShardBodyLength)
			for j := range len(row) {
				for offset := range ShardBodyLength {
					batches[i][j*ShardBodyLength+offset] = byte(int(row[j]) + offset*31 + offset/256)
				}
			}
		}
		return batches
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			input := makeBatches(tt.input)
			headers := append([][]byte(nil), input...)
			want := bytes.Join(makeBatches(tt.want), nil)
			Interweave(input, tt.columns)
			if got := bytes.Join(input, nil); !bytes.Equal(got, want) {
				t.Error("interwoven encoded shards differ from the expected rotation")
			}
			for i, header := range headers {
				if len(input[i]) != len(header) || cap(input[i]) != cap(header) {
					t.Fatalf("Interweave changed batch %d's length or capacity", i)
				}
				if len(header) > 0 && &input[i][0] != &header[0] {
					t.Errorf("Interweave replaced batch %d's backing array", i)
				}
			}
			again := makeBatches(tt.input)
			Interweave(again, tt.columns)
			if !reflect.DeepEqual(input, again) {
				t.Error("Interweave is not deterministic")
			}
		})
	}
}

func TestInterweaveAllocations(t *testing.T) {
	tests := []struct {
		name    string
		lengths []int
		columns uint8
	}{
		{name: "empty", columns: 3},
		{name: "square", lengths: []int{3, 3, 3}, columns: 3},
		{name: "uneven batches", lengths: []int{2, 3, 0, 4}, columns: 3},
		{name: "partial row", lengths: []int{5, 3}, columns: 3},
		{name: "multiple cycles", lengths: []int{12}, columns: 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			input := make([][]byte, len(tt.lengths))
			for i, length := range tt.lengths {
				input[i] = make([]byte, length*ShardBodyLength)
			}
			if got := testing.AllocsPerRun(100, func() {
				Interweave(input, tt.columns)
			}); got != 0 {
				t.Errorf("Interweave allocated %g times per call, want 0", got)
			}
		})
	}
}

func TestInterweaveInvalidInput(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		columns uint8
		lengths []int
	}{
		{name: "zero columns", columns: 0},
		{name: "zero columns with empty batch", columns: 0, lengths: []int{0}},
		{name: "zero columns with shards", columns: 0, lengths: []int{ShardBodyLength}},
		{name: "partial shard", columns: 3, lengths: []int{ShardBodyLength - 1}},
		{name: "trailing byte", columns: 3, lengths: []int{ShardBodyLength + 1}},
		{name: "partial later batch", columns: 3, lengths: []int{3 * ShardBodyLength, ShardBodyLength - 1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			input := make([][]byte, len(tt.lengths))
			original := make([][]byte, len(tt.lengths))
			for i, length := range tt.lengths {
				input[i] = bytes.Repeat([]byte{byte(i + 1)}, length)
				original[i] = bytes.Clone(input[i])
			}
			defer func() {
				if recover() == nil {
					t.Error("Interweave did not panic for invalid input")
				}
				if !reflect.DeepEqual(input, original) {
					t.Error("Interweave modified input before rejecting it")
				}
			}()
			Interweave(input, tt.columns)
		})
	}
}
