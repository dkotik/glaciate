package glaciate

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"testing"
	"testing/iotest"
)

func encodedTestShard(serial uint8, batch uint64) []byte {
	encoded := make([]byte, ShardLength)
	copy(encoded, ShardTelomeres)
	copy(encoded[ShardLength-ShardTelomeresLength:], ShardTelomeres)
	body := encoded[ShardTelomeresLength : ShardLength-ShardTelomeresLength]
	for i := range body[:ShardDataLength] {
		body[i] = byte(i) + serial
	}
	body[ShardDataLength] = serial
	copy(body[ShardDataLength+1:], EncodeBatchSerial(batch))
	binary.BigEndian.PutUint32(body[len(body)-2*ChecksumLength:], 0x12345678)
	binary.BigEndian.PutUint32(body[len(body)-ChecksumLength:], crc32.Checksum(body[:len(body)-ChecksumLength], castagnoliTable))
	return encoded
}

func TestShardValidate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(*Shard)
	}{
		{name: "valid"},
		{name: "data", mutate: func(s *Shard) { s.Data[0] ^= 1 }},
		{name: "shard serial", mutate: func(s *Shard) { s.ShardSerial ^= 1 }},
		{name: "batch serial", mutate: func(s *Shard) { s.BatchSerial ^= 1 << 32 }},
		{name: "file checksum", mutate: func(s *Shard) { s.FileChecksum ^= 1 }},
		{name: "stored checksum", mutate: func(s *Shard) { s.Checksum ^= 1 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			encoded := encodedTestShard(255, (1<<40)-1)
			body := encoded[ShardTelomeresLength : ShardLength-ShardTelomeresLength]
			shard := Shard{
				Data: body[:ShardDataLength], ShardSerial: 255, BatchSerial: (1 << 40) - 1,
				FileChecksum: 0x12345678,
				Checksum:     binary.BigEndian.Uint32(body[len(body)-ChecksumLength:]),
			}
			if tt.mutate != nil {
				tt.mutate(&shard)
			}
			err := shard.Validate()
			if tt.mutate == nil {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			var checksumErr *ShardChecksumError
			if !errors.As(err, &checksumErr) {
				t.Fatalf("Validate() = %v, want ShardChecksumError", err)
			}
			if checksumErr.BatchSerial != shard.BatchSerial || checksumErr.ShardSerial != shard.ShardSerial || checksumErr.Expected != shard.Checksum || checksumErr.Actual == checksumErr.Expected {
				t.Errorf("checksum error fields = %+v", checksumErr)
			}
		})
	}
}

func TestEachShard(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		count      int
		fragmented bool
	}{
		{name: "empty"},
		{name: "one shard", count: 1},
		{name: "multiple shards", count: 3},
		{name: "one byte reads", count: 2, fragmented: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var encoded []byte
			for i := range tt.count {
				encoded = append(encoded, encodedTestShard(uint8(i), (1<<40)-1)...)
			}
			var reader io.Reader = bytes.NewReader(encoded)
			if tt.fragmented {
				reader = iotest.OneByteReader(reader)
			}
			var shards []Shard
			for shard, err := range EachShard(t.Context(), reader) {
				if err != nil {
					t.Fatal(err)
				}
				shards = append(shards, shard)
			}
			if len(shards) != tt.count {
				t.Fatalf("shard count = %d, want %d", len(shards), tt.count)
			}
			for i, shard := range shards {
				body := encoded[i*ShardLength+ShardTelomeresLength : (i+1)*ShardLength-ShardTelomeresLength]
				if !bytes.Equal(shard.Data, body[:ShardDataLength]) {
					t.Errorf("shard %d data differs", i)
				}
				if shard.ShardSerial != uint8(i) || shard.BatchSerial != (1<<40)-1 || shard.FileChecksum != 0x12345678 || shard.Checksum != binary.BigEndian.Uint32(body[len(body)-ChecksumLength:]) {
					t.Errorf("shard %d decoded metadata is incorrect: serial=%d batch=%d fileCRC=%08x shardCRC=%08x", i, shard.ShardSerial, shard.BatchSerial, shard.FileChecksum, shard.Checksum)
				}
			}
		})
	}
}

func TestEachShardValidationErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		length     int
		corrupt    int
		validFirst bool
	}{
		{name: "partial prefix", length: 1, corrupt: -1},
		{name: "missing suffix byte", length: ShardLength - 1, corrupt: -1},
		{name: "truncated later shard", length: 77, corrupt: -1, validFirst: true},
		{name: "extra trailing byte", length: 1, corrupt: -1, validFirst: true},
		{name: "data corruption", length: ShardLength, corrupt: ShardTelomeresLength},
		{name: "shard serial corruption", length: ShardLength, corrupt: ShardTelomeresLength + ShardDataLength},
		{name: "batch serial corruption", length: ShardLength, corrupt: ShardTelomeresLength + ShardDataLength + 1},
		{name: "file checksum corruption", length: ShardLength, corrupt: ShardLength - ShardTelomeresLength - 2*ChecksumLength},
		{name: "stored checksum corruption", length: ShardLength, corrupt: ShardLength - ShardTelomeresLength - ChecksumLength},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			encoded := encodedTestShard(3, 42)[:tt.length]
			if tt.corrupt >= 0 {
				encoded[tt.corrupt] ^= 1
			}
			if tt.validFirst {
				encoded = append(encodedTestShard(0, 0), encoded...)
			}
			valid, failures := 0, 0
			for shard, err := range EachShard(t.Context(), bytes.NewReader(encoded)) {
				if err == nil {
					valid++
					continue
				}
				failures++
				if tt.corrupt < 0 {
					var lengthErr *ShardLengthError
					if !errors.As(err, &lengthErr) {
						t.Fatalf("error = %v, want ShardLengthError", err)
					}
					if lengthErr.Actual != tt.length || lengthErr.Expected != ShardLength {
						t.Errorf("length error = %+v", lengthErr)
					}
				} else {
					var checksumErr *ShardChecksumError
					if !errors.As(err, &checksumErr) {
						t.Fatalf("error = %v, want ShardChecksumError", err)
					}
					body := encoded[ShardTelomeresLength : ShardLength-ShardTelomeresLength]
					if checksumErr.Actual != crc32.Checksum(body[:len(body)-ChecksumLength], castagnoliTable) || checksumErr.Expected != shard.Checksum || checksumErr.BatchSerial != shard.BatchSerial || checksumErr.ShardSerial != shard.ShardSerial {
						t.Errorf("checksum error fields differ from decoded shard: %+v", checksumErr)
					}
				}
			}
			wantValid := 0
			if tt.validFirst {
				wantValid = 1
			}
			if valid != wantValid || failures != 1 {
				t.Errorf("valid=%d failures=%d, want %d and 1", valid, failures, wantValid)
			}
		})
	}
}

func TestEachShardControl(t *testing.T) {
	t.Parallel()
	failure := errors.New("read failed")
	tests := []struct {
		name      string
		cancel    bool
		readError bool
		earlyStop bool
	}{
		{name: "cancellation", cancel: true},
		{name: "reader error", readError: true},
		{name: "early stop", earlyStop: true},
		{name: "iterate again"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tt.cancel {
				cancel()
			}
			encoded := append(encodedTestShard(0, 0), encodedTestShard(1, 0)...)
			reader := bytes.NewReader(encoded)
			var input io.Reader = reader
			if tt.readError {
				input = iotest.ErrReader(failure)
			}
			seq := EachShard(ctx, input)
			for range 2 {
				reader.Reset(encoded)
				count := 0
				for _, err := range seq {
					count++
					if tt.cancel {
						if !errors.Is(err, context.Canceled) {
							t.Fatalf("error = %v", err)
						}
					} else if tt.readError {
						if !errors.Is(err, failure) {
							t.Fatalf("error = %v", err)
						}
					} else if err != nil {
						t.Fatal(err)
					}
					if tt.earlyStop {
						break
					}
				}
				want := 2
				if tt.cancel || tt.readError || tt.earlyStop {
					want = 1
				}
				if count != want {
					t.Errorf("yield count = %d, want %d", count, want)
				}
			}
		})
	}
}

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
