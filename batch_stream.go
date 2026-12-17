package glaciate

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"lukechampine.com/blake3"
)

type batchData [BatchQuorum][]byte

type batchDigests struct {
	crc32c uint32
	hash   [HashLength]byte
}

// batchStream verifies original source bytes after shard validation or repair.
// It does not keep references to shard data between batches.
type batchStream struct {
	cumulativeHash *blake3.Hasher
	cumulativeCRC  uint32
	fileChecksum   uint32
	batches        uint64
	sourceBytes    uint64
	finalDigests   batchDigests
	finalSeen      bool
	finalVerified  bool
	closed         bool
	err            error
}

func (s *batchStream) checkNext(serial uint64) error {
	if s.finalSeen {
		return fmt.Errorf("unexpected batch after final batch %d", s.batches-1)
	}
	if serial >= 1<<(8*ShardBatchSerialEncodedLength) {
		return errors.New("batch serial exceeds its encoded capacity")
	}
	if serial != s.batches {
		return fmt.Errorf("expected batch serial %d", s.batches)
	}
	return nil
}

// addBatch takes the ordered data shards after checkNext and returns just the
// source bytes. Non-final digests are verified here; the final batch must be
// checked with verifyFinal before its bytes are trusted.
func (s *batchStream) addBatch(data batchData, fileChecksum uint32) (batchData, error) {
	if s.batches != 0 && fileChecksum != s.fileChecksum {
		return batchData{}, fmt.Errorf("file CRC32C = %08x, want %08x: supply shards from one original", fileChecksum, s.fileChecksum)
	}
	first := data[0]
	padding, final, err := decodeBatchPadding(first)
	if err != nil {
		return batchData{}, err
	}
	want := batchDigests{
		crc32c: binary.BigEndian.Uint32(first[:ChecksumLength]),
		hash:   [HashLength]byte(first[ChecksumLength : ChecksumLength+HashLength]),
	}

	if s.cumulativeHash == nil {
		s.cumulativeHash = blake3.New(HashLength, nil)
	}
	data[0] = first[BatchPrefixLength:]
	size := batchDataCapacity - padding
	remaining := size
	for i, part := range data {
		n := min(remaining, len(part))
		for _, b := range part[n:] {
			if b != 0 {
				return batchData{}, fmt.Errorf("non-zero padding in shard %d", i)
			}
		}
		data[i] = part[:n]
		s.cumulativeCRC = crc32.Update(s.cumulativeCRC, castagnoliTable, data[i])
		_, _ = s.cumulativeHash.Write(data[i])
		remaining -= n
	}

	if final {
		s.finalDigests, s.finalSeen = want, true
	} else if err := s.verifyDigests(want); err != nil {
		return batchData{}, err
	}
	s.fileChecksum = fileChecksum
	s.batches++
	s.sourceBytes += uint64(size)
	return data, nil
}

func (s *batchStream) verifyDigests(want batchDigests) error {
	var digest [HashLength]byte
	if actual := s.cumulativeHash.Sum(digest[:0]); !bytes.Equal(actual, want.hash[:]) {
		return fmt.Errorf("cumulative BLAKE3 mismatch: computed %x, expected %x", actual, want.hash)
	}
	if s.cumulativeCRC != want.crc32c {
		return fmt.Errorf("cumulative CRC32C mismatch: computed %08x, expected %08x", s.cumulativeCRC, want.crc32c)
	}
	return nil
}

func (s *batchStream) verifyFinal() error {
	if s.finalVerified {
		return nil
	}
	if !s.finalSeen {
		return &MissingFinalBatchError{Batches: s.batches, SourceBytes: s.sourceBytes}
	}
	serial := s.batches - 1
	if err := s.verifyDigests(s.finalDigests); err != nil {
		return fmt.Errorf("final batch %d: %w", serial, err)
	}
	if s.cumulativeCRC != s.fileChecksum {
		return fmt.Errorf("final batch %d: file CRC32C mismatch: computed %08x, shard postscript %08x", serial, s.cumulativeCRC, s.fileChecksum)
	}
	s.finalVerified = true
	return nil
}

func (s *batchStream) close() error {
	if !s.closed {
		s.closed = true
		if s.err == nil {
			s.err = s.verifyFinal()
		}
		s.cumulativeHash = nil
	}
	return s.err
}
