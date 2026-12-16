---
title: Glaciate Format
---

All serial numbers are encoded as big endian unsigned integers.

Castagnoli hash is known for superior error detection and use in BitTorrent and iSCSI protocols.

## Constants

- `$DQS` = `7` data shards qorum per batch

## Batch

- 4 B Castognoli's circular redundancy cumulative checksum, including following data shard bytes and shard redudancy bytes
- 32 B cumulative BLAKE3 file hash, covering the original file bytes through the end of this batch's data
- 2 B batch padding to fit 28,480 (`$DQS` * 4074 - 38 B tag) plus `1` to mark the final batch even when it has zero padding
- 28,480 B of data (4074 * `$DQS` - 38 B tag)
- 4074 B of redundancy data per expansion level. With a single redundancy shard, eight encoded shards form a 32 KiB interleaving shard group.

### Cumulative file hash

Use one unkeyed BLAKE3 hasher with a 32-byte output per original file. Feed each batch's original file data into the same hasher in file order, then store a digest snapshot in that batch's hash field. Exclude format metadata, padding, and redundancy bytes.

## Shard

- 4 KiB shard size to match typical hard disk physical block size packing:
  - 4 B telomere prefix `::::`
  - 4074 B of data (4 * 1024 - 2 * 4 B telomeres - 5 B batch serial - 1 B shard serial - 2 * 4 B checksums)
  - 1 B shard serial number indicating order in the batch from 0 to 255
  - 5 B batch serial number
  - 4 B Castognoli's final circular redundancy, postscript
  - 4 B Castognoli's circular redundancy checksum for the shard without telomeres, postscript
  - 4 B telomere suffix `::::`
