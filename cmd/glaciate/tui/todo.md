# Bubble Tea shard inspector plan

## Scope and existing code

Build a read-only terminal inspector first, rather than combining inspection,
encoding, and restoration in one initial interface.

- `cmd/glaciate/main.go` connects `inspect` to the TUI through `cmdInspect`;
  default inflation and `checksum` behavior are unchanged.
- `cmd/glaciate/inflate.go` writes interleaved shards and can split them between
  files. Physical file position therefore differs from logical batch order.
- `glaciate.EachShard` reads 4096-byte records, decodes metadata, and invokes
  `Shard.Validate`. It returns the decoded shard with a checksum error, but
  returns an empty shard for an incomplete record, and stops after either error.
- `Shard.Validate` covers data, shard serial, batch serial, and final file CRC32C.
  It does not include telomeres or the stored shard checksum itself.
- `ShardLengthError` and `ShardChecksumError` already provide structured,
  localizable diagnostics.
- The implemented UI pins Bubble Tea v2.4.1, Bubbles v2.2.2, and Lip Gloss v2.1.1.
  `model.go` owns state/commands, `reader.go` handles bounded I/O, and `view.go`
  renders the inspector without reading files.

The implementation supports regular files and recursive, cancellable directory
discovery. Symlinks are skipped, and per-path failures remain visible without
preventing inspection of other discovered sources.

## 1. CLI integration and package boundaries

Add `cmd/glaciate/inspect.go` containing a thin `cmdInspect` action. Have it call
an exported entry point in the existing `cmd/glaciate/tui` directory, for example:

```go
func Run(ctx context.Context, paths []string) error
```

Use the CLI's signal-derived context for the program and its read requests.
Reject non-interactive execution clearly; retain `checksum` as the scriptable
validation command. Do not silently change the default command to launch the UI.
The inspector does not use `--output`; remove that inherited command-local flag
or explicitly document its lack of relevance when wiring the command.

Select and pin compatible stable releases of Bubble Tea, Bubbles, and Lip Gloss
at implementation time. Use one compatible API family throughout. No framework
version upgrade should be mixed into unrelated encoding logic.

Suggested files within `tui/`:

- `run.go`: terminal lifecycle and cancellation.
- `model.go`: application state, messages, `Init`, `Update`, and `View`.
- `reader.go`: bounded page reads and `EachShard` adaptation; no UI dependencies.
- `view.go`: layout, shard table, metadata panel, and hex rendering.
- `keys.go`: key bindings and contextual help.
- Corresponding reader, model, and rendering tests.

Start with one model and small rendering functions, not a large component tree.

## 2. Initial interface

Use an alternate-screen interface with these regions:

1. Header: selected source, file size, physical shard count, and trailing bytes.
2. Source list: switch between input/split files without assuming they belong
   together merely because their names look related.
3. Paginated shard visualization: a grid of shard icons, with a companion table
   or selected-shard summary showing physical index, byte offset, batch serial,
   shard serial, file CRC32C, and validation status.
4. Detail pane: decoded fields and a scrollable hex/ASCII view of the selection.
5. Footer: navigation help, loading state, errors, and scan progress when active.

For narrow terminals, show the table or detail pane as switchable views rather
than squeezing both beyond usefulness. Use text labels as well as color for
validation states. Escape control characters in file names and render arbitrary
payload bytes only as hex or safe printable ASCII, never as terminal sequences.

Suggested keys:

- Up/down or `j`/`k`: select a physical shard.
- Page up/down: navigate a page; Home/End: first/last record.
- Tab: change focus between source list, table, and detail.
- Enter: open details; Escape: close details or cancel a prompt.
- `g`: jump to a physical shard index or byte offset.
- `r`: refresh file metadata and invalidate cached data.
- `s`: start/stop a full validation scan (later phase).
- `?`: help; `q`/Ctrl-C: cancel outstanding work and quit.

Distinguish physical record index from encoded batch/shard serials everywhere.
Do not assume physical rows constitute a batch, or infer configured redundancy
from the greatest shard serial encountered in a single window.

### Shard visualization

Represent every physical shard in the current page with a Unicode icon:

- `◾` for an unfocused shard.
- `■` for the focused shard.

Lay out icons in a grid in physical file order, wrapping to the available
terminal width. Moving focus updates the metadata and hex/ASCII detail pane.
Keep the selected physical index stable when resizing; recompute grid positions
without changing shard identity or loading the entire file. Measure glyphs using
the UI library's terminal-cell width handling, not UTF-8 byte length, and reserve
consistent cell spacing to accommodate terminal/font differences.

Use color liberally and consistently:

- Valid shards from the same batch share a coordinated green palette, with
  gradual changes in tone across shard serials. Assign the batch's green base
  tone deterministically, then derive the within-batch gradient from the shard
  serial. Do not normalize against only the visible page: a shard must keep its
  color when paging, resizing, or returning from the cache.
- Use several distinguishable green tone families for different batches. Color
  cannot uniquely identify every batch, so always expose the batch serial in
  the selected-shard details and legend. Interleaving must not affect color:
  derive it from decoded identity, not physical position.
- All checksum-invalid shards use **one fixed orangish-red color**, regardless
  of batch, shard serial, page, or focus. This status overrides batch greens;
  focused invalid shards change to `■` but retain the same orangish-red color.
- Unread/unvalidated slots use a neutral tone, never a valid-shard green.
  Truncated records and I/O failures have distinct textual statuses; do not
  describe them as checksum mismatches or color them as validated batch members.
- Adapt green contrast to light/dark backgrounds and available terminal color
  depth. In monochrome or reduced-color environments, preserve the focus glyph,
  textual validation status, and batch/shard labels rather than relying on color.

Include a legend for focused/unfocused icons, valid batch gradients, checksum
failure, and not-yet-loaded states. Metadata on checksum-invalid records remains
untrusted even when it can be decoded. Show exact expected/computed checksums in
the detail pane rather than encoding error severity through different reds.

The visualization is strictly paginated: render only the current page's icons,
not one icon or one model entry per shard in the entire file. Page capacity is
exactly the number of shard cells that fit the available grid viewport after
reserving space for headers, details, pagination, and help. Do not load offscreen
shards to reach a fixed page size.

## 3. Asynchronous, bounded file slices

Use Bubble Tea's model/message/command lifecycle, not a separate background
loading loop. `Update` handles navigation, window-size, and completion messages,
updates loading state, and returns a `tea.Cmd` for any required I/O. The command
performs the read and validation asynchronously and returns an immutable result
message; only `Update` installs that result. Never read files, validate checksums,
or wait for I/O inside `Update` or `View`.

`Init` may request initial file metadata or window information through a command;
it must not read shard payloads before the grid viewport is known. Once metadata
and usable dimensions are available, `Update` emits the first page-load command.

Compute capacity as visible grid columns times visible grid rows, using measured
terminal-cell widths. Load only records needed for that page, capped by remaining
records at EOF. If no shard cell fits, render a terminal-too-small message and
issue no grid read. A narrow detail-only overlay requests only its one selected
record when it is not already cached. No neighboring-page prefetch, fixed 64-shard minimum, or
speculative offscreen loading is permitted.

Keep file offsets and indexes as `int64`; convert only bounded buffer lengths to
`int`. Clamp requested ranges and check arithmetic against the file size.

### Pagination for files of at least 100 TB

Treat large-file support as a correctness requirement, not just a rendering
optimization. A 100 TB file (100,000,000,000,000 bytes) contains 24,414,062,500
complete 4096-byte shards. Its page count depends on the current visible grid
capacity; do not assume a fixed records-per-page value. Shard counts and page
counts can exceed 32-bit integer limits, so use `int64` consistently for sizes, offsets, physical
indexes, page indexes, and totals. Do not convert these totals to `int`.

- Compute full records as `size / ShardLength` and trailing bytes as
  `size % ShardLength`. Include one partial record only when trailing bytes
  exist. Compute page counts with quotient/remainder, avoiding overflow-prone
  expressions such as `(size + pageBytes - 1) / pageBytes`.
- Calculate page starts and byte offsets using checked integer arithmetic;
  validate requested indexes against the file size before multiplying. Only
  convert the bounded page length or within-page indexes to `int`.
- Keep memory, read volume, and render work bounded by page size and the fixed
  cache budget, independent of total file size. Do not allocate slices, page
  button lists, per-batch palettes, or indexes proportional to total records or
  pages. Derive batch colors on demand.
- Provide previous/next page, first/last page, and direct jumps by page number,
  physical shard index, or byte offset. Display one-based page numbers while
  retaining zero-based internal indexes; validate input before conversion.
  Display `Page X of Y` and the visible physical index/byte ranges instead of
  enumerating every page. An empty source shows an empty state, not page 1 of 0.
- Use random-access reads for distant jumps, including the last page. Opening
  the inspector or jumping near 100 TB must not require reading preceding bytes,
  discovering every batch, or completing a background scan.
- A byte-offset jump selects its containing record and shows the exact offset
  within that record. Clamp reads at EOF and display the final partial record
  without pretending it is a complete valid shard.
- On resize or a pane-layout change, `Update` recomputes page capacity and the
  page containing the selected physical shard. Preserve that selection, cancel
  obsolete requests, and request only missing records in the newly visible page.
  Reuse overlapping cached records; shrinking the viewport must not trigger
  extra reads. Include layout/range identity in requests to reject old results.

### Read algorithm

1. `Update` handles navigation or a layout change, computes the exact visible
   page range, and checks which records are already cached. Moving focus within
   a loaded page emits no load command. On a miss, set loading state and return
   a page-load `tea.Cmd` capturing immutable range parameters, a file/session ID,
   and a monotonically increasing request generation.
2. The command opens the source read-only, stats it, and reads only missing
   visible record ranges using `ReadAt` or an `io.SectionReader`. Bound every
   read to its requested range, without buffering/read-ahead into another page.
   Close that command's file descriptor before returning. Never share a seek
   cursor between commands. Check cancellation between ranges/records.
3. Retain the bounded raw buffers and divide them into physical 4096-byte slots,
   plus any actual trailing partial slot. Never read an extra record to detect
   EOF: derive the page boundary from file metadata and handle short reads.
4. For each slot, call `EachShard(requestCtx, bytes.NewReader(slot))`, taking
   only its first result. This uses the existing decoder and validator without
   allowing an invalid slot to prevent inspection of later slots.
5. Record the decoded shard, validation error, physical offset, and available
   raw bytes. A checksum error still has useful decoded fields. A truncated
   slot has raw bytes and a length error, but no trustworthy decoded metadata.
6. Return one page-loaded or page-failed message containing the records and
   request identity. `Update` accepts it only when its session, generation, and
   visible range still match; it updates cache/loading/error state and returns
   any next command needed for the latest pending page.
7. `View` renders current model state and loading placeholders only. It never
   starts commands. Load another range only when an `Update` message makes
   uncached records necessary for the current visible page.

A one-slot reader is intentional: running one `EachShard` invocation over a
whole page would stop on the first corrupt record. No core iterator behavior
needs to change for the inspector.

Represent validation failures as row data, not command-fatal failures. Opening,
permission, or unrelated read errors are page failures. Preserve any short read
and its I/O error accurately; do not silently present missing bytes as zeroes.
A zero-length file is an empty source, not a fabricated invalid shard.

### Request and resource lifecycle

- Maintain a root context and a cancellable context for the current page request.
- Cancel obsolete requests when navigating rapidly or switching sources.
- Ignore late messages even after cancellation: ordinary file reads cannot be
  assumed to stop immediately just because a context was cancelled.
- Allow one active page-load command. `Update` coalesces rapid navigation into
  the latest desired range, cancels an obsolete request, and emits its replacement
  after the active command's completion message. Never block `Update` while
  waiting, and do not launch manual reader goroutines per key press.
- Cache only records loaded for previously visible pages, under a fixed 64 MiB
  byte budget with LRU eviction. No command runs merely to populate the cache. Key cached
  records by session and physical index so resize can reuse overlapping ranges.
  Account for both raw bytes and `EachShard`'s separate decoded buffers.
- Keep all model/cache mutation in `Update`. Workers return results and never
  mutate UI-owned state.
- Workers own and close their descriptors. On exit, cancel work and ensure
  bounded outstanding commands finish; terminal restoration must not depend on
  a successful read or validation.
- Compare available file identity, size, and modification metadata to the opened
  session. On a detected change, invalidate cached pages and ask for a refresh.
  This is change detection, not a guarantee of an atomic snapshot; inspection
  assumes the source remains unchanged while being read.

## 4. Inspection details and validation meaning

Display the full raw record, with annotated
 regions:

| Region | Offset within a 4096-byte record | Length |
| --- | ---: | ---: |
| Prefix telomere | 0 | 4 |
| Data | 4 | 4074 |
| Shard serial | 4078 | 1 |
| Batch serial, big endian | 4079 | 5 |
| Final file CRC32C | 4084 | 4 |
| Stored shard CRC32C | 4088 | 4 |
| Suffix telomere | 4092 | 4 |

Use format constants to derive offsets in code; do not duplicate these literal
numbers in the implementation.

For shard serial zero, additionally decode the batch prefix from `Shard.Data`:

- Cumulative source CRC32C.
- Cumulative BLAKE3 snapshot.
- Encoded padding-plus-one: zero means non-final; a positive value means final,
  with actual padding equal to that value minus one.

Mark metadata from checksum-failing shards as untrusted. A payload CRC match
means the encoded shard body is internally consistent; it does not prove the
original file's BLAKE3 has been verified, that all batches exist, or that enough
shards are available for recovery.

Show actual versus expected CRC values using `ShardChecksumError` and localize
its diagnostic with the existing error interface. Telomeres are excluded from
validation today: an unexpected marker may be shown as a separate framing
warning, but must not be mislabeled a shard CRC failure.

Avoid claiming every shard with serial >= 7 is a recovered shard: it is a parity
shard under the current format. Restoration and whole-file verification require
logical reassembly and are outside the first inspector milestone.

## 5. Optional asynchronous full scan

After interactive paging works, add an explicit full-scan action:

- This is a separate, explicitly requested operation, never automatic page
  prefetch. Without an active user-requested scan, inspect only visible records.
- Walk aligned ranges using the same validation adapter, continuing past invalid
  slots. Start and advance work through commands emitted by `Update`, reporting
  results through messages rather than mutating the model from a scan worker.
- Report counts of valid, corrupt, and incomplete records plus bytes examined.
- Emit aggregated progress at a bounded cadence, not a message per shard.
- Prioritize foreground page requests and avoid multiple scans of the same file.
- Keep payloads only for cached pages; do not retain all decoded shard data.
- Cancel independently of UI navigation. Navigating should not reset a scan.
- If parallelizing across sources, use the existing `errgroup` pattern with
  `SetLimit(min(glaciate.BatchQuorum+1, runtime.NumCPU()))`. Validation failures
  belong in results and must not cancel unrelated inspection work.

A later logical-batch view can index `(file checksum, batch serial, shard serial)`
to physical locations, while keeping duplicate candidates visible. File CRC32C
is a grouping hint, not a collision-proof identity. Large indexes need a separate
memory budget or an on-disk strategy; they are not part of bounded page caching.

Scanning arbitrary directories or embedded shards is another distinct feature.
The initial reader assumes alignment at byte zero. Resynchronizing after inserted
or deleted bytes needs an explicit framing-search policy and CRC confirmation;
blindly seeking the next multiple of 4096 does not solve misalignment.

## 6. General Bubble Tea best practices

### Model, messages, and commands

- Keep application state explicit in the model: selection, focus, dimensions,
  current source, loading/error states, and active request identity. Prefer clear
  states and transitions over combinations of booleans that can contradict each
  other. Store derived values only when doing so serves a measured purpose.
- Treat `Update` as the sole owner of model mutation. Keep `View` deterministic
  and free of side effects. Commands perform I/O and expensive computations;
  their completion messages describe results rather than modifying the model.
- Capture immutable inputs when creating commands. Never close over a mutable
  model pointer or let a worker mutate slices/maps already used by rendering.
- Define typed messages for success, failure, progress, and cancellation, carrying
  request identity where work can become obsolete. Distinguish cancellation from
  an actionable user-facing error, and reject stale results before applying them.
- Return commands; do not invoke their blocking work directly inside `Update`.
  Use the selected Bubble Tea version's command-composition APIs deliberately:
  concurrent batches do not guarantee result order. Chain dependent operations
  through completion messages rather than assuming command execution order.
- Keep work bounded and cancellable. Coalesce repeated requests and throttle
  progress updates. Do not create a timer, command, or goroutine on every render;
  schedule animation ticks only while that animation is active.

### Components, focus, and input

- Compose small child models only when they have meaningful independent state
  or behavior. Keep file reading and format interpretation outside presentation
  components, and avoid introducing a generic application framework prematurely.
- When forwarding messages to a child, retain both its returned model and its
  command. Route keyboard input to the focused component, while forwarding
  relevant resize, tick, and completion messages to their intended recipients.
- Centralize key bindings and derive help from the same definitions. Reserve
  global actions deliberately; typing in a jump/search prompt must not trigger
  normal navigation or quit bindings accidentally. Document Ctrl-C behavior.
- Make focus visible without relying only on color. Offer a complete keyboard
  workflow; mouse support is optional and must not be required for navigation.
- Keep validation errors close to their input or record, preserve useful context,
  and provide clear retry/cancel actions. Fatal errors should end the program
  through its normal lifecycle, not call `os.Exit` from a model or command.

### Layout, rendering, and accessibility

- Recompute layout from window-size messages and propagate usable dimensions to
  children. Account for borders, padding, help, and status regions before sizing
  content. Handle tiny or initially unknown dimensions without negative sizes.
- Use terminal display-cell measurements and ANSI-aware truncation/wrapping,
  not byte or rune counts. Consider Unicode width, long paths, and translated
  labels; keep selection stable across layout changes.
- Render only visible content. Avoid constructing enormous strings or rebuilding
  file-wide data structures in `View`. Keep caches explicitly bounded and avoid
  blocking the event loop with formatting or computation over an entire file.
- Reuse styles and semantic color roles. Respect terminal color capabilities and
  light/dark backgrounds; pair color with text or symbols, maintain contrast,
  and keep loading, empty, error, and success states distinguishable.
- Show immediate feedback for asynchronous actions and a useful empty state.
  Keep progress updates readable rather than flickering, and preserve keyboard
  responsiveness while work is pending.

### Terminal lifecycle and diagnostics

- Let Bubble Tea own terminal input, rendering, and alternate-screen restoration.
  Avoid `fmt.Print` and ordinary logger output to the active UI terminal; use an
  explicitly configured log file or an in-model diagnostics view instead.
- Pass the application context into the program and its commands. Cancel owned
  work and close owned resources on every exit path, including initialization
  failures. Do not close caller-owned streams implicitly.
- Use framework-supported terminal release/restore facilities when launching an
  interactive external program; do not have two programs competing for raw input.
- Keep non-interactive CLI behavior separate from the TUI. Pin compatible library
  versions and use their matching lifecycle APIs instead of mixing examples from
  incompatible Bubble Tea releases.

### Testability

- Test model transitions as message-in/model-and-command-out behavior without a
  real terminal. Inject I/O and control command completion order so cancellation,
  stale results, and errors are deterministic; avoid sleeps for synchronization.
- Test rendering at representative sizes and color capabilities, using focused
  assertions or small snapshots. Cover keyboard focus, prompts, Unicode widths,
  empty/loading/error states, and resize behavior—not just the happy-path screen.
- Run race detection for asynchronous code and separately test terminal cleanup.
  Verify that repeated navigation and quit do not leak descriptors, goroutines,
  timers, or unbounded cached data.

## 7. Tests and delivery order

Use table-driven tests with named subtests and `t.Context()`.

1. **Reader first:** valid pages, nonzero offsets, split/interleaved layouts,
   corruption followed by a valid record, short tail, empty source, read errors,
   cancellation, and bounded reads. Use injected `io.ReaderAt` implementations
   for deterministic delays and errors rather than timing-dependent sleeps.
   Per the implementation constraint, all file fixtures and reader simulations
   must remain at or below 1 MB. Do not create, read, scan, or simulate larger
   file contents. Check large-number pagination using pure integer calculations
   only, alongside small-file tests for last-page reads, partial tails, exact
   visible ranges, and bounded allocations. Large-file I/O is not validated.
2. **Model:** navigation, page boundaries, stale messages, source switching,
   coalescing requests, cache eviction, refresh, and cancellation. Exercise
   `Update` with messages without requiring an interactive terminal. Assert that
   navigation/resize emits the expected command, no payload loads before usable
   dimensions exist, cached focus changes emit none, commands read exactly the
   missing visible slots, shrinking reads nothing extra, and stale results cannot
   populate the current view. Verify there is no prefetch or EOF-probe shard.
3. **View:** narrow/wide layouts, readable error states, untrusted metadata,
   control-character escaping, and hex output. Verify `◾` versus `■`, stable
   within-batch green gradients across pages, the single orangish-red checksum
   failure color even when focused, neutral unloaded states, terminal-cell
   spacing, and monochrome readability. No filesystem access in rendering.
4. **CLI wiring:** inspect dispatch, non-terminal behavior, and unchanged inflate
   and checksum behavior. Add separately tagged integration tests for full
   encode-to-inspect flows and terminal lifecycle where appropriate.
5. **Validation:** full race-enabled Go test suite, vet, and manual checks for
   resize, large files, rapid navigation, corruption, and Ctrl-C cleanup.

Implementation milestones:

- [x] Wire `inspect` to a Bubble Tea shell with help and clean cancellation.
- [x] Implement/test viewport-sized `EachShard` reads inside commands emitted by `Update`, with no offscreen loading.
- [x] Add source navigation, paginated shard icon grid, and hex/metadata details.
- [x] Implement deterministic green batch gradients and one orangish-red checksum-failure color.
- [x] Implement 64-bit direct pagination and bounded resource use independent of file size; verify arithmetic and small-file behavior without large-file I/O.
- [x] Add a byte-budgeted LRU cache, stale-result protection, refresh, and small-terminal layouts.
- [x] Add explicitly requested, cancellable full-scan progress and recursive directory discovery.
- [x] Consider logical-batch grouping and restoration: retain the read-only inspector boundary. Defer a persistent logical index and restoration to a separately designed feature; CRC32C alone cannot safely identify original files or resolve duplicate shards.

Issues and follow-up validation appended during implementation:

- [ ] Large-file I/O (including 100 TB files) has deliberately not been exercised.
  All new file fixtures and reader simulations are at most 1 MB, as requested;
  pure integer metadata tests exercise pagination boundaries without file access.
- [ ] Manually assess glyph appearance and green/red contrast across real terminal
  emulators, fonts, light/dark themes, and reduced-color configurations. Automated
  rendering tests cover width, glyphs, escaping, and monochrome-readable labels;
  headless program tests exercise alternate-screen restoration and cancellation.
- [ ] Directory discovery currently reports its results as one completion message;
  very large directory trees may warrant incremental source-list delivery and an
  explicit metadata-list budget. File payload paging and scanning remain bounded.
- [ ] The initial display region is capped at 240 columns by 80 rows to bound
  rendering and page memory for pathological size messages. Larger terminals use
  that bounded region rather than filling every available cell.
- [ ] Misalignment recovery, whole-file BLAKE3 verification, duplicate-aware logical
  indexing, and restoration are not provided by this inspector. Scans validate
  records aligned at byte zero and do not resynchronize after inserted/deleted bytes.
