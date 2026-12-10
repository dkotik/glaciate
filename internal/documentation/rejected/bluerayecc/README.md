# Blu-ray error-correction data flow

Blu-ray's error-correction coding (ECC) protects recorded data against read errors caused by scratches, dust, recording defects, and other damage. This document follows a conventional 64 KiB ECC cluster through the write and read paths; it assumes the reader already understands Reed–Solomon coding.

## Where ECC fits

Blu-ray applies ECC inside the drive's physical recording format, below the filesystem and application. On a write, the drive adds error-detection information, generates protection for the payload and address/control information, and interleaves the result before channel encoding and recording. On a read, it reverses that process and returns corrected logical sectors.

The protection has three complementary parts:

- **LDC (Long Distance Code)** supplies parity for the user data and its error-detection fields.
- **BIS (Burst Indicator Subcode)** separately protects address/control information. Its decoding results also help locate burst damage in the neighboring LDC stream.
- **EDC (Error Detection Code)** is a four-byte check on each user-data sector, used to verify the recovered sector.

An application normally sees 2,048-byte logical sectors, not LDC or BIS codewords. A normal sector image therefore contains the logical data returned by the drive, not the physical ECC representation described here.

## 1. Add protection when writing data

For each ECC cluster, the recording path:

1. **Groups the input into sectors.** A cluster contains 32 sectors of 2,048 user bytes, totaling 65,536 bytes (64 KiB).
2. **Adds per-sector error detection.** Each sector receives a four-byte EDC, producing 32 data frames of 2,052 bytes, or 65,664 bytes altogether.
3. **Scrambles the data frames.** The frames, including their EDC fields, are scrambled before LDC encoding. This is a reversible transformation for recording-signal characteristics, not encryption.
4. **Generates LDC parity.** The scrambled bytes are arranged as 216 rows by 304 columns. Each column becomes an RS(248,216) codeword with 32 parity bytes. The resulting 304 codewords occupy 248 × 304 = 75,392 bytes, including 9,728 parity bytes.
5. **Protects address/control information separately.** A further 720 bytes of address/control information form 24 BIS codewords using RS(62,30). Adding 32 parity bytes per codeword produces 1,488 BIS bytes.
6. **Interleaves and combines the streams.** The LDC bytes are rearranged into 496 rows of 152 bytes, and BIS into 496 rows of three bytes. Each combined row contains four 38-byte LDC fields separated by three one-byte BIS fields.
7. **Adds physical framing and records the result.** Frame synchronization, channel modulation, and other physical-format provisions turn this byte layout into the recorded signal.

Conceptually, each of the cluster's 496 recording frames contains:

```text
[sync] [38 LDC bytes] [BIS] [38 LDC bytes] [BIS]
       [38 LDC bytes] [BIS] [38 LDC bytes]
```

The two lines above represent one frame. Its LDC and BIS fields total 155 bytes; synchronization is additional. An LDC field can contain interleaved user-data, EDC, or parity symbols—it is not simply a contiguous slice of the original file.

Interleaving distributes neighboring recorded bytes among different codewords. It does not add protection bytes or correct errors by itself; it changes how physical damage is distributed across the codes that perform correction.

### Example cluster size and overhead

Before synchronization, channel modulation, and other physical recording overhead, one cluster contains:

| Component | Bytes |
| --- | ---: |
| User data | 65,536 |
| Sector EDC fields | 128 |
| LDC parity | 9,728 |
| BIS address/control information | 720 |
| BIS parity | 768 |
| **Total** | **76,880** |

That is 11,344 bytes, or about **17.3%**, beyond the user payload. This is the overhead of this byte-level representation, not the total expansion from user bytes to recorded channel bits.

## 2. Locate damaged regions when reading

The drive first recovers channel timing and frame synchronization, demodulates the signal, and separates the LDC and BIS streams. It then reverses the relevant interleaving to obtain their codewords.

BIS is decoded first. Because its short codewords have substantial protection, the drive can often recover BIS even when the adjacent LDC stream contains a significant burst of damage. BIS decoding identifies corrected BIS symbol positions, which can be mapped back to locations in the recorded stream.

Those positions act as clues about neighboring LDC bytes. For example, damage at consecutive BIS positions can indicate that the intervening 38-byte LDC field was also affected. Frame-sync damage can provide another boundary clue. The decoder can mark such a field as suspect and map its byte positions through the inverse interleaving into erasure locations for the LDC codewords.

This is why BIS bytes are distributed throughout each frame rather than stored together at the end of the cluster: they provide regularly spaced observations of the physical read quality.

**BIS is not a checksum over the LDC bytes between BIS positions.** An intact BIS byte does not prove that its neighboring payload is intact, and a damaged BIS byte does not prove that every neighboring LDC byte is wrong. Burst marking is an inference from the observed damage; the exact marking and retry policies depend on the decoder implementation. LDC decoding must also handle errors that those clues do not locate.

## 3. Correct and return the data

The drive decodes the LDC codewords using the recovered symbols and any erasure locations inferred from the burst indicators. The interleaving helps distribute a contiguous physical defect among codewords instead of concentrating all of its damage in one codeword.

If correction succeeds, the drive restores the data-frame order, descrambles the frames, and checks each sector's EDC against its recovered user bytes. It removes the EDC fields and returns the requested 2,048-byte logical sectors. If the data cannot be recovered and verified, the drive may retry the read; unsuccessful recovery ultimately results in a read error rather than a guarantee of usable data.

In short, the read path is:

```text
recorded signal
  -> recover synchronization and demodulate
  -> separate and deinterleave BIS and LDC
  -> decode BIS and locate likely burst damage
  -> map suspect LDC positions to erasures
  -> decode LDC
  -> restore ordering and descramble
  -> verify sector EDC and return user data
```

## What repair does—and does not do

This is **read-time correction inside the drive**. Recovering a sector does not remove a scratch or rewrite its original recording. Defect management and any relocation of data on writable media are separate from ECC decoding.

Recovery depends on the distribution of damage across codewords and on recovering enough of the recorded structure. The 17.3% byte overhead does not mean an arbitrary 17.3% of a disc can be destroyed without losing data. Excessive damage within particular codewords, lost synchronization, or an unreadable cluster can defeat recovery. ECC cannot replace a missing disc or serve as an independent backup.

EDC detects accidental corruption; it does not provide cryptographic authenticity. Applications needing end-to-end integrity or protection against deliberate modification need their own checks or authentication above the drive's ECC layer.

## References

- [Blu-ray Disc Association, *Physical Format Specifications for BD-RE*, fifth edition, §5.2](https://blog.ligos.net/images/The-Reliability-Of-Optical-Disks/White_Paper_BD-RE_5th_20180216.pdf)
- [LDC/BIS construction, interleaving, and burst-assisted decoding, EP2463858A2, §3, paragraphs 0200–0225](https://data.epo.org/publication-server/rest/v1.2/patents/EP2463858NWA2/document.html)
