---
title: Glaciate Format
---

All serial numbers are encoded as big endian unsigned integers.

Castagnoli hash is known for superior error detection and use in BitTorrent and iSCSI protocols.

## Constants

- `$DQS` = `7` data shards qorum per batch

## Batch

- 4 B cumulative Castagnoli CRC32C of the original file bytes through this batch
- 32 B cumulative BLAKE3 hash of those same original bytes
- 2 B padding field: `0` for a non-final batch, otherwise the number of zero padding bytes plus `1`. A full final batch uses `1`.
- 28,480 B of source data and any zero padding (4074 * `$DQS` - 38 B tag)
- 4074 B of redundancy data per expansion level. With a single redundancy shard, eight encoded shards form a 32 KiB interleaving shard group.

### Cumulative file checksums

Feed each batch's original file bytes in batch-serial order into one CRC32C and one unkeyed 32-byte BLAKE3 hasher per original file. Store a snapshot of both in the batch tag. Exclude format metadata, padding, and redundancy bytes from both digests. The final batch's BLAKE3 snapshot represents the complete original file; the final CRC32C is also stored in each shard's file-checksum field.

## Shard

- 4 KiB shard size to match typical hard disk physical block size packing:
  - 4 B telomere prefix `::::`
  - 4074 B of data (4 * 1024 - 2 * 4 B telomeres - 5 B batch serial - 1 B shard serial - 2 * 4 B checksums)
  - 1 B shard serial number indicating order in the batch from 0 to 255
  - 5 B batch serial number
  - 4 B final file CRC32C, filled in during finalization
  - 4 B shard CRC32C covering the data and both serial fields and, after finalization, the final file CRC32C. It excludes both telomeres and the stored shard CRC32C itself.
  - 4 B telomere suffix `::::`
