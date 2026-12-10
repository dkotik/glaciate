---
title: Glaciate Format
---

## Constants

- `$DQS` = `7` data shards qorum per batch

## Batch

- 4 B Castognoli's 32-byte circular redundancy checksum for the `Batch[5:]`
- 2 B batch padding to fit 28,323 (`$DQS` * 4047 - 6 B tag)
- 28,323 B of data (4047 * `$DQS` - 6 B tag)
- 4047 B of redundancy data per expansion level. With a single redundancy shard, eight shards will line up to 64 KiB interleaving shard group, which matches the standard BlueRay ECC block

## Shard

- 4 KiB shard size to match typical hard disk physical block size packing:
  - 4 B telomere prefix `::::`
  - 32 B Blake3 file hash
  - 4 B Castognoli's 32-byte circular redundancy checksum for the `Shard[4+32+5:]`
  - 4 B batch serial number with maximum supported file size of 110.6 TiB (2^32 * `$DQS` * 4047 B)
  - 1 B shard serial number indicating order in the batch from 0 to 255
  - 4047 B of data (4 * 1024 - 4 - 32 - 4 - 4 - 1 - 4)
  - 4 B telomere suffix `::::`
