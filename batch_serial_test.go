package glaciate

import (
	"bytes"
	"testing"
)

func TestNewBatchSerial(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   uint64
		want []byte
	}{
		{name: "zero", in: 0, want: []byte{0, 0, 0, 0, 0}},
		{name: "one", in: 1, want: []byte{0, 0, 0, 0, 1}},
		{name: "byte boundary", in: 256, want: []byte{0, 0, 0, 1, 0}},
		{name: "big endian", in: 0x0102030405, want: []byte{1, 2, 3, 4, 5}},
		{name: "maximum", in: 1<<40 - 1, want: []byte{255, 255, 255, 255, 255}},
		{name: "overflow", in: 1 << 40},
		{name: "maximum uint64", in: ^uint64(0)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if tt.want == nil {
				defer func() {
					if recover() == nil {
						t.Error("NewBatchSerial did not panic for an overflowing serial")
					}
				}()
				EncodeBatchSerial(tt.in)
				return
			}
			if got := EncodeBatchSerial(tt.in); !bytes.Equal(got, tt.want) {
				t.Errorf("NewBatchSerial(%d) = %x, want %x", tt.in, got, tt.want)
			}
		})
	}
}
