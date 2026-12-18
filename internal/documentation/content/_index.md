---
title: Glaciate
---

**Glaciate: File Armor for the Paranoid.** Protect files from partial loss or corruption by adding redundancy.

## Install

With [Go](https://go.dev/doc/install) installed, run:

```sh
go install github.com/dkotik/glaciate/cmd/glaciate@latest
```

Make sure Go's binary installation directory is on your `PATH`. To see the available commands and options:

```sh
glaciate --help
```

## Protect a file

Choose whether to store the protected data in separate pieces or together in one file. These are alternative ways to protect the same input.

### Split into pieces

```sh
glaciate split --redundancy=80% myfile
```

Splitting spreads the protected data across output files. Keep the pieces on independent storage when you want protection against the loss of a storage device.

### Keep the pieces together

```sh
glaciate inflate --redundancy=80% myfile
```

Inflating keeps the data and its redundancy in one output file. This is convenient when protecting against partial corruption without managing multiple files.

To encode standard input, name `-` as the source and specify a file destination:

```sh
producer | glaciate --output archive.gla -- -
```

Pipes are read as data arrives. Glaciate keeps up to 113,920 bytes of pipe input
for replay in memory; that is not a limit on the stream size. Standard output
is not an encoding destination because finalizing shards requires seeking.

`--redundancy` sets the minimum growth over the original size, counting the
batch tag, shard tags, and telomeres across all output files. Glaciate chooses
the fewest whole parity shards per full batch that meet the target, with at
least one even at `0%`. Whole shards and final-batch padding can make the
actual growth larger than requested.

For more control over protection settings, consult the command's help:

```sh
glaciate split --help
glaciate inflate --help
```

## Restore

Pass the available protected files for one original to Glaciate. Naming any
split part also finds its matching siblings in the same directory:

```sh
glaciate restore --output recovered backup.2of3.gla
```

Glaciate reads aligned shards from the supplied files (or individual `.glashard`
files produced by `extract`) and uses valid shards to reconstruct the original
content. Before writing each batch, it verifies the cumulative CRC32C and BLAKE3
of the recovered source bytes. Restoration requires a final batch and verifies
its BLAKE3 and both stored final CRC32C values. A failed restoration removes
its partial output. If `--output` is omitted, the destination is derived from
the first input's name. Existing files are not overwritten.

## Understand recovery limits

Glaciate uses boundary markers, called *telomeres*, to locate shards and Reed–Solomon redundancy to recover missing or damaged data. Recovery requires enough usable shards in **every shard group** needed by the original file.

A redundancy setting is not a guarantee that an arbitrary percentage of a file can be lost. The distribution of damage matters: concentrated damage can exhaust a group's recovery capacity even when most of the protected data remains intact.

Redundancy is not a substitute for independent backups. Keep separate copies of important files and test restoration before relying on an archival workflow.

## Use the Go library

Import `github.com/dkotik/glaciate` to use Glaciate in a Go application. See the [API reference](https://pkg.go.dev/github.com/dkotik/glaciate) for exported functions and options, or browse the [source code on GitHub](https://github.com/dkotik/glaciate).
