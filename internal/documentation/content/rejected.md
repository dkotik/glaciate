---
title: Rejected Ideas
---

# Rejected Data Preservation Techniques

- CRC-64 rolling hash:
  - it requires a shard manifest to match the discovered shards to
  - shard manifest itself can be damaged or lost
- Buzhash:
  - same reasons to reject as rolling hash
  - slower when encoding
  - requires a shared seed, hard-coded or in the manifest
