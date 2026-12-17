---
title: Rejected Ideas
---

- [ ] Explain why we are not using CRC-64 rolling hash or buzhash instead of telomeres? Because rolling hash requires a manifest.

# Rejected Data Preservation Techniques

- CRC-64 rolling hash:
  - it requires a shard manifest to match the discovered shards to
  - shard manifest itself can be damaged or lost
- Buzhash:
  - same reasons to reject as rolling hash
  - slower when encoding
  - requires a shared seed, hard-coded or in the manifest
