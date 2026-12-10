

- 4 KiB shard size to match typical hard disk physical block size packing:
  - 4 B telomere prefix `::::`
  - 32 B Blake3 file hash
  - 4 B Castognoli's 32-byte circular redundancy checksum for the shard
  - 4 B shard serial order, implying maximum file size of 16 TB (2^32 * 4 KiB)
  - 1 B shard group order
  - 1 B shard group configuration (Quorum + Total)
  - 4 B count of padding bytes in this shard
  - 4046 B of file data
  - 4 B telomere suffix `::::`
- 64 KiB interleaving shard group to match the standard BlueRay ECC block
