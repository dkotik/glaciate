package glaciate

import "testing"

func TestEncodeShardSerial(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		serial uint8
	}{
		{name: "zero", serial: 0},
		{name: "one", serial: 1},
		{name: "high bit", serial: 128},
		{name: "maximum", serial: 255},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := EncodeShardSerial(tt.serial)
			if len(got) != 1 {
				t.Fatalf("encoded length = %d, want 1", len(got))
			}
			if got[0] != tt.serial {
				t.Errorf("EncodeShardSerial(%d) = %x, want %02x", tt.serial, got, tt.serial)
			}
		})
	}
}
