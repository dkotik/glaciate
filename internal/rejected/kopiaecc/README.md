# Kopia error-correction data flow

Kopia's optional error-correction coding (ECC) protects encoded repository content against storage corruption such as bit rot. This document follows the data through Kopia's write and read paths; it assumes the reader already understands Reed–Solomon coding and does not explain the coding algorithm.

## Where ECC fits

Kopia composes ECC with its content encryption transform. On a write, it encrypts the content first and then passes the encrypted bytes to ECC. On a read, it reverses that order: ECC validates and, when possible, reconstructs the encrypted bytes before the encryption layer decrypts them.

ECC is configured in the repository's content format with an algorithm and an overhead percentage. The overhead setting guides the data-to-parity layout; CRC fields and padding also contribute to the actual stored size. Kopia's documentation says ECC must be enabled when creating a repository and cannot currently be enabled retroactively for an existing one.

## 1. Add protection when writing content

For each input received by the ECC transform—which is the encrypted payload in Kopia's normal transform chain—the encoder:

1. **Records the input length.** It prepends the length as a four-byte big-endian value. This lets the reader distinguish the original payload from the prefix and any padding.
2. **Chooses a layout.** The configured overhead and input size determine the number and size of data and parity shards and whether the input is handled as one block or several. Small inputs use a layout sized for small files; large inputs are split into bounded blocks.
3. **Pads where needed.** Data is padded so the shards in each block have the required size. Padding is removed during decoding using the stored original length.
4. **Generates parity and checksums.** For each block, Kopia generates parity shards. It also calculates a CRC32 for every data and parity shard.
5. **Writes the encoded representation.** Each stored shard is prefixed by its four-byte CRC32. Parity records are written first, followed by data records. The length prefix is part of the encoded data.

Conceptually, the stored ECC stream is:

```text
[CRC32][parity shard] ... [CRC32][parity shard]
[CRC32][data shard]   ... [CRC32][data shard]
```

### Example block sizes at 20% configured overhead

With Kopia's current automatic shard sizing and the default ECC implementation, a large, full ECC block at 20% overhead uses 128 data shards and 17 parity shards, each 64 bytes. That gives:

- **Input capacity:** 128 × 64 = 8,192 bytes (8 KiB) per full ECC block.
- **Parity:** 17 × 64 = 1,088 bytes (about 1.06 KiB).
- **CRC fields:** (128 + 17) × 4 = 580 bytes.
- **Stored size:** 8,192 + 1,088 + 580 = 9,860 bytes, about **20.4%** more than the 8,192-byte input capacity.

The four-byte original-length prefix occupies part of the first block's capacity, so that block holds up to 8,188 bytes of encrypted payload; later full blocks hold up to 8,192 bytes. These are typical full-block figures, not a promise that every content item expands by exactly 20%: small items use a different layout, and a final partially filled block changes the overall ratio. The configured percentage is an overhead target used to choose the layout; CRC fields and boundary effects affect the realized size.

For multi-block inputs, parity records for the blocks precede the data records, in block order. The exact shard sizes and counts come from the repository's ECC settings and the input size; they are not described by this diagram.

## 2. Detect damaged shards when reading

After Kopia reads the encoded bytes from storage, the ECC decoder uses the repository's ECC settings and the stored length to parse the same block and shard layout. For each shard it:

1. Reads the shard's stored CRC32.
2. Recomputes CRC32 over the shard bytes.
3. Compares the computed value with the stored value.

If they differ, Kopia treats that shard as damaged and marks it unavailable to the reconstruction step. This applies to both data and parity shards. Damage to the CRC field itself also causes a mismatch, so the corresponding shard is discarded even if its payload bytes happen to be intact.

The CRC32 check is the error detector: it identifies which shard contents should not be trusted. It does not repair them on its own.

## 3. Reconstruct and return the content

Kopia asks the ECC encoder to reconstruct the data shards for each block, using the shards that passed their CRC checks. If enough usable information remains under the configured layout, the damaged data shards can be rebuilt. If too many shards in a block are unavailable, reconstruction fails and the read returns an error rather than claiming to have repaired the content.

Once the data shards are reconstructed, Kopia reads the saved input length, removes the four-byte prefix and any padding, and returns the recovered encrypted payload. The outer transform then decrypts it and passes the original content to the caller.

In short, the read path is:

```text
stored encoded bytes
  -> verify each shard's CRC32
  -> mark mismatching shards unavailable
  -> reconstruct data shards from usable shards
  -> remove length prefix and padding
  -> decrypt and return content
```

## What repair does—and does not do

This is **read-time repair in memory**: the decoder reconstructs a usable payload for the current read. The ECC transform does not write the corrected bytes back to the repository, so it is not a persistent scrub or self-healing storage operation.

Recovery is limited by the configured protection for each block. A block with more damaged shards than its layout can recover will fail. ECC also depends on the expected encoded structure; it is not a general recovery mechanism for a missing blob or arbitrary changes to the blob's length or layout. CRC32 is intended to detect accidental corruption, not malicious tampering or intentional changes.

Kopia's ECC feature is documented as experimental. Storage providers may also provide their own redundancy or integrity checks, so the extra overhead may not be useful for every repository.

## References

- [Kopia ECC documentation](https://kopia.io/docs/advanced/ecc/)
- [ECC encoding and decoding](https://github.com/kopia/kopia/blob/master/repo/ecc/ecc_rs_crc.go)
- [ECC configuration in the format provider](https://github.com/kopia/kopia/blob/master/repo/format/format_provider.go)
- [Transform ordering](https://github.com/kopia/kopia/blob/master/repo/format/encryptor_wrapper.go)
- [Discussion of read-time correction and lack of write-back](https://github.com/kopia/kopia/issues/2328)
