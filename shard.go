package glaciate

const (
	// DefaultShardRedundancy is the default number of redundant shards to store for each batch.
	DefaultShardRedundancy = 1

	// ShardLength is the total encoded shard size in bytes, including telomeres.
	ShardLength = 4 * 1024
	// ShardTelomeres marks both ends of an encoded shard.
	ShardTelomeres = "::::"
	// ShardTelomeresLength is the size of either boundary marker in bytes.
	ShardTelomeresLength = len(ShardTelomeres)
	// ShardBodyLength is the encoded shard length before the writer adds telomeres.
	ShardBodyLength = ShardLength - 2*ShardTelomeresLength
	// ShardBatchSerialEncodedLength is the size of the batch serial number in bytes.
	ShardBatchSerialEncodedLength = 5
	// ShardSerialInBatchEncodedLength is the size of the shard serial number in bytes.
	ShardSerialInBatchEncodedLength = 1
	// ShardDataLength is the data capacity of a shard in bytes without both telomeres, batch serial number, shard serial number, and two checksums.
	ShardDataLength = ShardBodyLength - (ShardBatchSerialEncodedLength + ShardSerialInBatchEncodedLength + 2*ChecksumLength)
)

type Shard struct {
	Data        []byte
	ShardSerial uint8
	BatchSerial uint64
	Checksum    uint32
	// FilePostscript  Checksum
	// ShardPostscript Checksum
}

// EncodeShardSerial encodes serial as exactly one byte. Endianness makes no difference for a single byte—big-endian and little-endian representations are identical. []byte{i} produces exactly that byte on every architecture.
func EncodeShardSerial(i uint8) []byte {
	return []byte{i}
}
