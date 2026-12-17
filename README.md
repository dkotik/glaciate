# Glaciate: File Armor for the Paranoid

[![https://pkg.go.dev/github.com/dkotik/glaciate](https://pkg.go.dev/badge/github.com/dkotik/glaciate.svg)](https://pkg.go.dev/github.com/dkotik/glaciate)

Protect files from partial loss or corruption.

## Usage

```sh
# Installation:
go install github.com/dkotik/glaciate/cmd/glaciate@latest

# Split a file into multiple shards:
glaciate split --redundancy=80% myfile

# Inflate a file by keeping all the shards together:
glaciate inflate --redundancy=80% myfile

# Restore one original by naming any available split part:
glaciate restore --output recovered backup.2of3.gla
```

Pass only shards from the same original. For a split input, restore looks for
matching regular files in the same directory and reads those parts in numeric
order. Name symlinks or parts in other directories explicitly. Restore also
accepts `.glashard` files produced by `extract`. Without `--output`, it
removes `.gla` and the split marker from the first input's name, or appends
`.restored` to other names. It never overwrites an existing file, and it checks
the restored file against the stored file CRC32C before reporting success.

## Why do you need Glaciate?

Around year 2000, the [**Pararchive**](https://en.wikipedia.org/wiki/Parchive) program became popular for protecting files from data degradation in storage or during network transfer when downloading files from [Usenet](https://en.wikipedia.org/wiki/Usenet). It increased file robustness by adding parity data to the file and splitting it into shards. As long as you could gather a certain number of shards, you could restore the original file.

As network and storage reliability increased, **Pararchive** fell out of favor. Almost every common device, network protocol, or backup utility includes error detection and correction in some form today.

You need glaciate if you are paranoid regarding the necessity of preserving certain files through the worst possible external damage and hardware failures. Glaciate adds two more layers that increase the chances of file recovery:

1. Telomeres: same byte repetition sequences that surround data shards and protect the boundary between them.
2. Polynomial Reed-Solomon recovery codes: additional data that allows the restoration of the original as long as quorum of data shards of available.

## Development Roadmap

- [ ] Add "repair shard" command that will flip bytes until checksum passes
- [ ] restore should validate the batch by its own CRC and validate the final rolling CRC and rolling blake3
- [ ] reedsolomon.NewStream so RAM stays bounded by buffer sizes rather than total dataset size.
- [ ] releases must be compiled with `-tags=nopshufb` without PSHUF register optimizations, which might be pattented by StreamScale v. Cloudera lawsuit decision.
- [ ] Add a slower shard iterator that reads by telomeres rather than 4kb chunks; it must be used in `extract` and `restore` commands; in `inspect` command it should be used if there is a string of shards failing iteration - is that occurs seek back to the first failing shard minus 8kb, switch the iterator and keep going; same for `Validator`

## Shard Format

Glaciate uses a telomere encoder to guard block boundaries. Telomeres are repetitions of ":" padding characters, eleven by default. Occurrences of ":" and "\\" within the block data are escaped using "\\". The telomere encoder helps preserve block boundaries in severely damaged files. Even if some blocks are thrown out of alignment by shortening, they can be isolated from healthy blocks and partially recovered:

| Telomeres | Checksum1 | Checksum2 | Size | Quorum | Order | Batch | Data... | Telomeres |
|-----------|-----------|-----------|-----------|-----------|-----------|-----------|-----------|-----------|
| 11 bytes | 4 bytes | 4 bytes | 8 bytes | 1 byte | 1 byte | 2 bytes | ... | 11 bytes |

The checksums are Castognoli's 32-byte circular redundancy codes. The first one validates all the shard data that follows it until the next telomere boundary. The second validates the original source file. It will be the same for all related shards created from the same source file. Likewise, `size` is the size in bytes of the original file.

Quorum is the number of whole shards required for restoring any of the missing ones. Order is the shard position in its batch of shards. Batch is the serial order of batches. The total number of batches is:

```go
math.Ceil(fileSize / (shardSize * quorum))
```

All the shard metadata fits in about 20 bytes per shard, yet it allows file restoration from a shuffled set of shards pulled from multiple files, as long as the quorum of each batch is intact. The size field is necessary for calculating the padding bytes that will be dropped from the final batch.

## Shard Inspection

Open the read-only terminal inspector with encoded files or directories:

```sh
glaciate inspect backup.1of2.gla backup.2of2.gla
glaciate inspect ./backups
```

The inspector loads only the shards visible on the current page. `◾` represents
an unfocused shard and `■` the selection; green gradients identify batch/shard
serials, while every checksum failure uses the same orangish-red color. Inspect
physical offsets, decoded metadata, and raw hex/ASCII without modifying sources.
Corrupt shards do not prevent browsing later records. Directory discovery is
recursive and skips symlinks.

- Arrows or `h`/`j`/`k`/`l`: navigate the grid; Page Up/Down: change page.
- Tab/Shift-Tab: switch source/grid/detail focus; up/down selects a source when
  the source list is focused.
- Enter: open details; arrows scroll hex rows when details have focus; Escape:
  return to the grid.
- `g`: jump to a zero-based shard index, `b:BYTE`, or one-based `p:PAGE`.
- `r`: refresh metadata and cached records; `s`: explicitly start/stop a full
  validation scan; `?`: help; `q` or Ctrl-C: quit.

The UI requires terminal input and output; inherited `--output` is ignored.
Use `glaciate checksum FILE...` to report CRC32C checksums without a terminal
UI. If any of the first eight shard-sized records validates, it reports the
stored file CRC32C and logs invalid shards to stderr while scanning. If none
validates, it checksums the input bytes directly. Inspection checks individual
shard CRC32C values, not whole-file BLAKE3 or recovery completeness.
File size and positions use 64-bit arithmetic, and reading/cache memory does not
scale with the total file size. Large-file I/O has not been exercised: all new
file fixtures and test reads are limited to 1 MB or less.

## Inspiration

- ArVid <https://jacobfilipp.com/arvid-vhs/>
  - Used Non-Return-to-Zero encoding with 5-second zeroed intervals: the idea similar to telomeres.
  - “Reed-Solomon with Interleaving” correcting up to 3 defective bytes in a code group, and a loss of up to 450 consecutive bytes. After reading data from tape, the software performed a CRC32 check for errors, operating on every 512-byte block.
- [akalin/gopar](https://github.com/akalin/gopar): Go implementation of the original Par1 and Par2 formats.
- [Par3 Specification](https://parchive.github.io/doc/Parity_Volume_Set_Specification_v3.0.html#chunking-and-deduplication): specification doomed by over-engineering for the next generation of **Pararchive**.
