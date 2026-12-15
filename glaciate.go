/*
Package glaciate protects files from partial loss or corruption.

It reduces the risk of data loss or corruption by using telomeres and Reed-Solomon polynomial oversampling for error correction.
*/
package glaciate

import (
	"hash"
	"hash/crc32"
	"io"
)

const (
	// HashLength is the size of a BLAKE3 hash in bytes.
	HashLength = 32
	// ChecksumLength is the size of a CRC-32C checksum in bytes.
	ChecksumLength = crc32.Size
)

type (
	Hash     [ChecksumLength]byte
	Checksum [ChecksumLength]byte
)

// castagnoliTable sources [crc.New] with 0x82f63b78
// polynomial. It is known for superior error detection
// and use in BitTorrent and iSCSI protocols.
var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

func NewCastagnoliHash() hash.Hash32 {
	return crc32.New(castagnoliTable)
}

var telomeres = []byte(ShardTelomeres)

func writeTelomeres(w io.Writer) (err error) {
	_, err = w.Write(telomeres)
	return err
}
