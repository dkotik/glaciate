# Glaciate: File Armor for the Paranoid

[![https://pkg.go.dev/github.com/dkotik/glaciate](https://pkg.go.dev/badge/github.com/dkotik/glaciate.svg)](https://pkg.go.dev/github.com/dkotik/glaciate)
[![https://github.com/dkotik/glaciate/actions?query=workflow:test](https://github.com/dkotik/glaciate/workflows/test/badge.svg?branch=main&event=push)](https://github.com/dkotik/glaciate/actions?query=workflow:test)
[![https://coveralls.io/github/dkotik/glaciate](https://coveralls.io/repos/github/dkotik/glaciate/badge.svg?branch=main)](https://coveralls.io/github/dkotik/glaciate)
[![https://goreportcard.com/report/github.com/dkotik/glaciate](https://goreportcard.com/badge/github.com/dkotik/glaciate)](https://goreportcard.com/report/github.com/dkotik/glaciate)
![https://img.shields.io/badge/Zero-AI-0099ff?style=flat-square&logo=rootme&logoColor=white&labelColor=004018](https://img.shields.io/badge/Zero-AI-0099ff?style=flat-square&logo=rootme&logoColor=white&labelColor=004018)

Protect files from partial loss or corruption.

## Usage

```sh
# Installation:
go install github.com/dkotik/glaciate/cmd/glaciate@latest

# Split a file into multiple shards:
glaciate split --redundancy=80% myfile

# Inflate a file by keeping all the shards together:
glaciate inflate --redundancy=80% myfile

# Restore the original file from shards in the current folder:
glaciate restore *.gla
```

## Why do you need Glaciate?

Around year 2000, the [**Pararchive**](https://en.wikipedia.org/wiki/Parchive) program became popular for protecting files from data degradation in storage or during network transfer when downloading files from [Usenet](https://en.wikipedia.org/wiki/Usenet). It increased file robustness by adding parity data to the file and splitting it into shards. As long as you could gather a certain number of shards, you could restore the original file.

As network and storage reliability increased, **Pararchive** fell out of favor. Almost every common device, network protocol, or backup utility includes error detection and correction in some form today.

You need glaciate if you are paranoid regarding the necessity of preserving certain files through the worst possible external damage and hardware failures. Glaciate adds two more layers that increase the chances of file recovery:

1. Telomeres: same byte repetition sequences that surround data shards and protect the boundary between them.
2. Polynomial Reed-Solomon recovery codes: additional data that allows the restoration of the original as long as quorum of data shards of available.

## Development Roadmap

- [ ] Allow `os.Stdin` streaming. Capture data content type and checksum while streaming to a temporary file. Then, run the `split`, `inflate`, or `scatter` command as normal.
- [ ] Restore should recover all possible files rather than the first one, unless an index is provided.
- [ ] Make sure small shard sizes can accommodate the maximum possible number of blocks for large source files before starting encoding.
- [ ] Add "repair shard" command that will flip bytes until checksum passes?
- [ ] Use interleaving to mix blocks.
- [ ] Use reedsolomon.WithLeopardGF16(true) to bump maximum shards from 256 to 65,536, allowing handling back up files up to ~1TB in size.
- [ ] reedsolomon.NewStream so RAM stays bounded by buffer sizes rather than total dataset size.
- [ ] Explain why we are not using CRC-64 rolling hash or buzhash instead of telomeres? Because rolling hash requires a manifest.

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

Glaciate can produce the list of all data shards in given sources. The index information may be used to attempt manual restoration of damaged shards.

```sh
glaciate inspect encoded-0-0.gla encoded-0-1.gla > index.json
```

## Inspiration

- ArVid <https://jacobfilipp.com/arvid-vhs/>
  - Used Non-Return-to-Zero encoding with 5-second zeroed intervals: the idea similar to telomeres.
  - “Reed-Solomon with Interleaving” correcting up to 3 defective bytes in a code group, and a loss of up to 450 consecutive bytes. After reading data from tape, the software performed a CRC32 check for errors, operating on every 512-byte block.
- [akalin/gopar](https://github.com/akalin/gopar): Go implementation of the original Par1 and Par2 formats.
- [Par3 Specification](https://parchive.github.io/doc/Parity_Volume_Set_Specification_v3.0.html#chunking-and-deduplication): specification doomed by over-engineering for the next generation of **Pararchive**.
