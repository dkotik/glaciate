# Seekable input and batch iterator switching

## Recommendation

Change the internal `inflate` input to `io.ReadSeeker` so the producer can
retry an uncommitted batch with a different iterator. Use an open regular file
directly, including stdin redirected from a regular file. A pipe or terminal
is not seekable, even though `os.Stdin` has a `Seek` method.

Wrap non-seekable stdin in a fixed **113,920-byte in-memory replay buffer**:
`4 * (glaciate.BatchQuorum*glaciate.ShardDataLength - glaciate.BatchPrefixLength)`.
It holds four batches' worth of original bytes, including any lookahead. Fill
it on demand and release committed bytes so the input stream can be much larger
than the buffer. The adapter supports bounded rewind, not arbitrary seeking.

## 1. Make the input contract explicit

In [inflate.go](inflate.go), change only the input type at first:

```go
func inflate(ctx context.Context, w glaciate.BatchWriter, r io.ReadSeeker, redundancy uint8) error
```

- Start at the caller's current offset. Do not rewind the input to byte zero or
  require `SeekEnd`. When adding checkpoints, capture the starting position
  with `Seek(0, io.SeekCurrent)` before any buffered reads. The caller owns and
  closes the source.
- `cmdInflate` already opens paths with `os.Open`. Pass ordinary files through
  directly without allocating a replay buffer. Leave the public
  `EachPrefixedChunk` API unchanged. The tests using `iotest.OneByteReader` and
  `iotest.ErrReader` need seekable test doubles that preserve their short-read
  and failure cases; `bytes.Reader` already satisfies the new signature.
- Keep `BatchWriter` unchanged. Source seeking and output finalization are
  separate: [writer.go](../../writer.go) seeks, reads, and writes each output
  when patching the final file CRC32C and extending each shard's CRC. This plan
  does not add stdout output.

## 2. Switch at a logical batch boundary

[EachPrefixedChunk](../../batch.go) creates its own `bufio.Reader`, starts its
batch serial at zero, and updates the BLAKE3 and input CRC32C before yielding. It uses `Peek(1)` to tell a full final batch from a non-final batch.
That peek can advance the underlying file cursor by more than one byte. A new
iterator started at that physical cursor can skip buffered source bytes, and
recreating the current iterator would also reset its serial and BLAKE3 hasher.

Separate **reading a candidate** from **accepting it** before introducing the
alternative:

1. Extract the fixed-size read and EOF lookahead into a shared input helper.
   Keep the existing `EachPrefixedChunk` as an adapter with its current public
   behavior. In `inflate`, let the candidate iterator return the next unpadded
   range of original bytes and whether EOF makes it final. Reading a candidate
   must not advance shared digests, assign its serial, or write output.
2. The producer goroutine owns the input cursor, active iterator, next source
   offset (`int64`), next serial, and cumulative CRC32C and BLAKE3 hashers.
   The source offset starts at the initial seek position and advances only by
   the number of original bytes in an accepted batch. Check offset arithmetic
   and keep it independent of encoded lengths and the physical read cursor.
3. On an explicit switch request, stop the old iterator and discard its
   candidate and private read-ahead buffer. If using `iter.Pull2`, call its
   `stop` before seeking. Keep the source's replay buffer alive across the
   switch: it holds the bytes that cannot be reread from a pipe. Seek to the
   saved offset with `io.SeekStart`, verify the returned position, and start
   the replacement there. Retry the same serial with the same digest state.
   For example, after accepting 28,480 source bytes, restart at the starting
   position plus 28,480, even if the underlying reader has read farther ahead.
   Allow at most one fallback per checkpoint initially. A real read, seek, or
   encoding error should fail the operation, not trigger a retry.
4. On acceptance, feed the unpadded bytes to the two hashers exactly once and
   put their snapshots and the final-padding field into the batch prefix.
   Call `NewBatch` as usual, add the result to the current interleaving group,
   and advance the logical offset and serial. If using the replay adapter,
   tell it to release bytes before the new offset at that point; do not wait
   for the whole interleaving group to be written. Do not roll back or retry
   a batch after mutating its digest state; an encoding or output failure at
   that point aborts the command. Do not flush a partial interleaving group
   just because the input iterator changed.

The first alternative should change **how we read**, not the on-disk layout.
Derive the 28,480-byte source capacity from the format constants. Every
non-final batch must be full and use a zero padding field. The final batch uses
`padding + 1`, including `1` for a full final batch; empty input still produces
one final batch. Short reads alone do not mean EOF. An iterator that needs to
emit short non-final batches, change parity width midstream, or revisit already
accepted bytes needs a separate design, not just a seek.

Only the producer may read or seek the source. The interleaver and writer keep
processing accepted batches, in order, through the existing bounded pipeline.
Preserve the single-worker path, cancel on error, wait for the workers, and
finalize output only after successful completion. Keep passing the command
context to finalization: the `errgroup` work context is canceled by `Wait`
even on success.

## 3. Adapt stdin at the CLI boundary

Use stdin as an opt-in source: `glaciate --output archive.gla -- -`.
Inflation is the root command's default action. No arguments still show help,
and `-` requires a nonempty file destination before reading stdin. The action
reads from `c.Reader`, which defaults to `os.Stdin`.

Probe stdin with `Seek(0, io.SeekCurrent)` if it can seek, without consuming
bytes. A working seekable source goes straight to `inflate` from its current
position. Native pipes and terminals use the replay adapter directly: some
devices accept a seek to the current position without supporting rewinds.
Readers with no `Seek` or an expected non-seekable error (such as `ESPIPE` on
Unix) also use the replay adapter; unrelated seek failures are reported.
Stdin remains caller-owned. Named non-regular inputs are rejected before a
blocking open, with guidance to pipe them through `-`. Output creation
remains exclusive (`O_EXCL`) and split naming is unchanged.

### Replay window contract

1. Allocate one fixed-capacity ring buffer for non-seekable stdin. Track three
   `int64` offsets from the start of the supplied stream: the start of the next
   uncommitted batch (the checkpoint), the read cursor, and the end of the
   buffered bytes. Retain everything from the checkpoint to the buffered end,
   including lookahead. Only the producer may advance the checkpoint after
   accepting a batch; reads and seeks never evict bytes on their own.
2. Read retained bytes first. At the buffered end, read only as much new input
   as requested and as fits in the remaining window. Do not prefill the buffer
   or wait for the entire stream. If upstream returns bytes with `io.EOF`, keep
   the bytes and replay them before reporting EOF; propagate other read errors
   rather than treating them as the end of the stream.
3. Support `SeekStart` and `SeekCurrent` within the retained range, including
   the buffered end as a cursor position. Reject `SeekEnd` and out-of-range
   seeks without moving the cursor or consuming input. Keep the checkpoint
   notification internal to the producer and adapter; ordinary files need no
   such notification.
4. If a read at the buffered end needs more room than remains, return any bytes
   that fit. If more input is needed but the window is full, report a distinct
   replay-window error, not `io.EOF`. Require the alternate iterator to fit its
   entire speculative read, including EOF lookahead and any prefetch, in the
   window before a commit. If it cannot, choose the standard iterator for pipes
   up front or require a seekable input for that mode. Never overwrite bytes
   needed for a retry.

Context checks alone cannot interrupt a `Read` blocked on an idle pipe.
On Unix, the producer polls the input descriptor and an anonymous wake-up pipe.
On other platforms, native stdin must support read deadlines. The producer
uses the pipeline context so both command cancellation and output errors wake
an idle input. It does not close borrowed stdin or abandon a blocked goroutine.
For injected readers without an interrupt mechanism, cancellation takes effect
when `Read` returns.

## 4. Delivery and validation

- [x] Change the internal signature and update its callers and test readers.
  Verify that ordinary file encoding is byte-for-byte unchanged, including
  split output and finalization.
- [x] Factor candidate reading and producer-owned stream state. Use a forced
  switch in tests, before any commit and after a commit with unread lookahead
  still buffered. Cover a switch mid-interleaving group, a failed seek, and a
  rejected candidate that must not contribute bytes or digests. Compare the
  finished archive byte-for-byte against one produced without a switch.
- [x] Add the explicit stdin source and replay adapter. Cover a seekable source
  positioned away from zero, a pipe, and a reader with an unsupported `Seek`.
  Use a small stream spanning multiple replay windows to test buffer wraparound,
  replay without rereading stdin, and releasing bytes after each commit. Test
  seeks on and just outside the retained bounds, a full window that must not
  report EOF, bytes returned with EOF, and read failures. Verify that an idle
  pipe can be canceled, stdin is not closed by the command, and an output
  collision does not consume input.
- [x] Test empty input, a short final batch, exact batch multiples, and one
  byte past a batch boundary. Run `validate` and `restore` on small single and
  split outputs to verify serials, cumulative CRC32C and BLAKE3, final CRC32C,
  and the exact restored bytes. Keep every fixture at or below 1 MB; exercise
  faults with controlled readers and writers, not large or sparse files.
- [ ] Add the real alternative only after documenting how far it reads ahead,
  why it switches, and how it signals a switch versus an input error. Run the
  focused tests, race-enabled integration suite, and `go vet` before enabling
  it by default. The fixed-size reader remains the only production iterator;
  forced replacements in tests exercise the switching mechanism.
