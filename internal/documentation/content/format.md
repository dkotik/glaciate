---
title: Glaciate Format
---

All serial numbers are encoded as big endian unsigned integers.

## Constants

- `$DQS` = `7` data shards qorum per batch

## Batch

- 32 B Blake3 rolling file hash, including following data bytes
- 4 B Castognoli's circular redundancy rolling checksum, including following data bytes
- 2 B batch padding to fit 28,522 (`$DQS` * 4082 - 38 B tag)
- 28,522 B of data (4082 * `$DQS` - 38 B tag)
- 4082 B of redundancy data per expansion level. With a single redundancy shard, eight shards will line up to 64 KiB interleaving shard group, which matches the standard BlueRay ECC block

## Shard

- 4 KiB shard size to match typical hard disk physical block size packing:
  - 4 B telomere prefix `::::`
  - 5 B batch serial number
  - 1 B shard serial number indicating order in the batch from 0 to 255
  - 4082 B of data (4 * 1024 - 6 - 8)
  - 4 B Castognoli's final circular redundancy, postscript
  - 4 B Castognoli's circular redundancy checksum for the shard without telomeres, postscript
  - 4 B telomere suffix `::::`
