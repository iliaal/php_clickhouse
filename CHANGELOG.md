# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

- `insertFromStream()` stops buffering cells when PHP queues a memory-limit
  error, rather than continuing to allocate until the worker terminates
  without running shutdown functions.
- Row and nested tuple conversion stop before starting another cell when PHP
  has queued a memory-limit error. Wide rows and tuples no longer keep
  allocating until the hard limit terminates the worker without shutdown.

- `selectToStream()` writes floats with the fewest digits that read back the
  same. It kept 14 by default, so `12345678901234.56` was exported as
  `12345678901235`. `0.1 + 0.2` is now `0.30000000000000004`, not `0.3`, and
  `insertFromStream()` refuses that text for a `Decimal` column with a smaller
  scale. Values from `1e14` to below `1e17` are now written without an
  exponent.
- `selectToStream()` writes a false `Bool` as `0`. It wrote an empty cell,
  which read back as a missing value.
- `selectToStream()` quotes CSV text that starts or ends with a space or tab.
  ClickHouse trims unquoted fields by default, so `" a"` loaded as `"a"`.
- `selectToStream()` writes an empty string as `""` in CSV. By default ClickHouse
  read the empty field it wrote before as the column default, or as `NULL` in a
  `Nullable` column.
- After a failed `select()`, `execute()` or `resetConnection()` whose
  reconnect also failed, `insert()`, `writeStart()` and `insertFromStream()`
  reconnect. With `ping_before_query` off they threw "connection is closed"
  after the server was back, until another kind of query reconnected.
- `insertFromStream()` no longer drops empty strings from one-column TSV and
  CSV input. A blank line is now a row when the only column is `String`,
  `FixedString` or an `Enum` with an empty name, which includes a trailing
  blank line. Other column types still skip blank lines.
- Float and `Point` strings, and associative `Map` float keys, are read with
  `.` as the decimal point under any `LC_NUMERIC` locale. A comma-decimal
  locale made inserts reject `"1.5"` and accept `"1,5"`. Values in the
  subnormal range, such as `"4.9e-324"`, are now accepted.
- Inserting empty maps into a `Map` column whose values can only be written as
  ordered pairs, such as `Map(String, Array(String))`, no longer throws
  "Unsupported Map value type" when the maps of a batch or of one nested array
  are all empty. A batch that holds no map at all, only empty `Array(Map)`
  values, is still refused.
- PHP arrays bind to `Array` parameters with spaces in the type.
  `{ids: Array(UInt32)}` threw "PHP array value requires an Array(...) typed
  parameter".
- PHP arrays bind to `Array` parameters of `BFloat16` and of SQL number names
  such as `BIGINT`, `INTEGER` and `NUMERIC(10, 2)`. Their elements were sent
  quoted, which the server refuses.

### Performance

- `insertFromStream()` copies CSV and TSV text in runs, not byte by byte. 100,000 rows of six short columns: CSV 74.6 -> 55.7 ms,
  TSV 70.1 -> 61.0 ms; 20,000 rows with about 400 bytes of text: CSV 47.8 -> 38.4 ms, TSV 46.7 -> 30.1 ms; last cells of 64 to
  256 KiB: 53 to 55% faster. TSV with an escape after every two letters is slower, 56.2 -> 58.4 ms (+4%). Median of 15 alternating
  fresh process pairs (9 for the large cells), into a `Null` table so storage is excluded, PHP 8.3.6, ClickHouse 26.6.2.81,
  compression off, Intel Xeon Processor @ 2.10GHz.
- `selectToStream()` scans TSV and TSVWithNames cells and headings of at
  least 64 bytes for escaped bytes in fixed 256-byte windows (including the
  TabSeparated aliases), falling back to the original byte loop for short or
  dense escape runs. Exporting 8,192 generated shipment rows with ID, address,
  notes and amount 32 times used 38.5% less client CPU; the ID/notes/amount
  projection used 27.1% less (median paired reductions, seven alternating
  process pairs, PHP 8.4.28, ClickHouse 26.6.2.81, compression off, AMD EPYC
  9V74 Linux x86-64). Short and numeric controls had noisy timings; exported
  bytes are unchanged. Doubling cell sizes containing repeated escaped lines
  retains linear scan work, including when other escape bytes are absent.

- Formatted `Time` and `Time64` reads with fewer than 1,000 whole hours
  write the hour, minute and second digits directly. Selecting three formatted
  time columns from 16,384 synthetic shipment rows 72 times used 951.180 ->
  543.839 ms of client CPU (42.8% less by ratio of medians); mixed rows used
  775.155 -> 553.842 ms (28.6% less). Medians of nine alternating process
  pairs, PHP 8.4.28, ClickHouse 26.6.2.81, compression off, AMD EPYC 9V74
  Linux x86-64. Wider wire values keep the existing formatter; signs,
  fractional digits, raw reads and returned values are unchanged.

- Non-binary `FixedString` reads skip trailing zero padding in whole words,
  including nested values and uncached dictionary strings. Selecting the ID
  and padded 256-byte shipment code from a materialized 16,384-row table
  sixteen times used 105.467 -> 66.961 ms of client CPU; 128-byte codes used
  53.540 -> 41.861 ms (median of 11 alternating process pairs, PHP 8.4.28,
  ClickHouse 26.6.2.81, compression off, AMD EPYC 9V74 Linux x86-64).
  Full-width and binary controls showed no reliable difference; output is
  unchanged.
- Inserts convert `UUID`, `Int128` and `UInt128` text, and text and integers for `Decimal` columns, faster. `insert()` of 50,000 rows into
  one column of a `Null` table: `Decimal(18,4)` text 11.0 -> 5.1 ms, `Decimal(38,18)` text 26.3 -> 7.5 ms, `UUID` 15.1 -> 6.6 ms
  (median of 9 process pairs, PHP 8.3.6, ClickHouse 26.6.2.81, compression off, Linux x86-64 Xeon @ 2.10GHz).
- Reads write `Int128`, `UInt128` and `Decimal` text faster when the number, without its decimal point, is 2^64 or more in size.
  `select()` of 50,000 rows of one column: `Int128` 31.3 -> 8.0 ms, `UInt128` 31.3 -> 7.2 ms, `Decimal(38,18)` 15.4 -> 6.1 ms
  (median of 9 process pairs, PHP 8.3.6, ClickHouse 26.6.2.81, compression off, Linux x86-64 Xeon @ 2.10GHz).
- `select()` and the row iterators read `Array` elements and `Map` keys and values that are plain numbers, `Bool`, `DateTime` epochs or
  `String` without a type lookup for each. `select()` of 2,000 `Array(Int32)` cells of 256: 7.6 -> 3.1 ms; 20,000 `Array(UInt64)` of 8:
  4.3 -> 2.8 ms; 20,000 `Map(String, String)` of 5: 8.5 -> 7.7 ms (fastest of 63, PHP 8.3.6, compression off, Linux x86-64 Xeon @ 2.30GHz).
- `select()`, `selectStatement()`, `selectStream()` and `selectStreamCallback()` resolve plain number, `Bool`, `DateTime` and `String`
  columns once per block, not per cell. `select()` of 100,000 rows: eight numbers 27.5 -> 17.6 ms, eight mixed columns 34.1 -> 26.5 ms
  (median of 9 process pairs, PHP 8.3.6, ClickHouse 26.6.2.81, compression off, Linux x86-64 Xeon @ 2.10GHz).
- `selectStream()` and `selectStreamCallback()` rows of a block share their column names, and `selectStream()` rows also share
  repeated `LowCardinality` and `Enum` strings, as `select()` rows do. 100,000 rows of eight columns: `foreach` 43.5 -> 31.0 ms,
  callback 52.7 -> 40.8 ms, `iterator_to_array()` 85.0 -> 43.7 MB (median of 45, PHP 8.3.6, Linux x86-64 Xeon @ 2.10GHz).
- `selectToStream()` CSV and CSVWithNames fields and column headings of
  at least 64 bytes scan for CSV special bytes and copy runs in bulk;
  a quoted run shorter than eight bytes returns to the byte-wise loop
  for the remainder. Exporting the ID, notes and amount from 8,192
  generated shipment records with quoted handling instructions and
  newlines sixteen times used 28.0% less client CPU (median paired
  reduction over eleven alternating process pairs, PHP 8.4.28,
  ClickHouse 26.6.2.81, compression off, AMD EPYC 9V74 Linux x86-64).
  Short, quote-dense, numeric and TSV controls had noisy timings; output
  is unchanged.
- Nonempty `Array(UInt16)` and `Array(Int16)` reads with contiguous
  two-byte elements and available nesting depth convert directly to PHP
  integers, retaining per-element memory-limit checks and the ordinary
  layout fallback. On 8,192 materialized telemetry rows with 32 unsigned
  and 32 signed readings each, query and PHP row conversion took 18.19 ms
  instead of 35.55 ms (11 alternating process pairs, AMD EPYC 9V74 Linux
  x86-64, PHP 8.4.28 NTS, ClickHouse 26.6.2.81, compression off). Mixed
  rows including a scalar ID and UInt8/UInt32 arrays took 33.30 ms instead
  of 45.28 ms; the control without 16-bit arrays showed no clear
  difference. Returned values and types are unchanged.

- Nonempty `Array(UInt8)`, `Array(Int8)` and `Array(Bool)` reads with
  contiguous one-byte elements and available nesting depth convert directly
  after validating the range, retaining per-element memory-limit checks.
  On a materialized 8,192-row telemetry table with 32 unsigned readings,
  32 signed readings and 16 flags per row, query and PHP row conversion
  took 22.86 ms instead of 38.74 ms (13 alternating pairs, AMD EPYC 9V74
  Linux x86-64, PHP 8.4.28 NTS, ClickHouse 26.6.2.81, compression off).
  Mixed rows including a scalar ID and 16 UInt16 readings took 36.87 ms
  instead of 47.09 ms; returned values and types are unchanged.
- `select()` and `selectStreamCallback()` store a `LowCardinality` or `Enum` string once per block, for up to 2,048
  strings per column used twice or more on average. `select()` of 100,000 rows with three `LowCardinality(String)`
  columns and an `Enum8`: 22.6 -> 20.2 ms, 51.4 -> 37.9 MB (median of 210, PHP 8.3.6, Linux x86-64 Xeon @ 2.80GHz).
- Inserts convert `Array` columns of numbers, strings, dates, UUIDs, IPs and `Bool` without a temporary copy, unless a
  row holds a PHP reference. `insert()` of 2,000 rows with 768 floats each into `Array(Float32)`: 42.3 -> 22.3 ms, 38 -> 6 MB
  of extra memory (median of 7 runs, PHP 8.3.6, ClickHouse 26.6.2.81, compression off, Linux x86-64 Xeon @ 2.30GHz).
- Inserts likewise convert `Array(Nullable(T))` of those types, `Array(LowCardinality(T))` and string-keyed `Map` rows without
  a copy. `insert()` of 20,000 rows of 10 cells: `Map(LowCardinality(String), String)` 22.4 -> 14.6 ms, 15.5 -> 7.5 MB extra;
  `Array(Nullable(Float64))` 9.3 -> 6.9 ms, 6.9 -> 2.9 MB (median of 5 process pairs, same versions, settings and Xeon).
- Inserts also convert those types without a copy in `Tuple`, `Array(Tuple)` and `[key, value]` pair `Map` rows. `insert()` of 20,000
  rows of 10 `Tuple(String, Float64)`: 47.3 -> 18.0 ms, 17.2 -> 6.7 MB extra, but 39.5 -> 47.6 ms if only the last tuple has its keys
  out of order (median of 9 process pairs, PHP 8.3.6, ClickHouse 26.6.2.81, compression off, Linux x86-64 Xeon @ 2.10GHz).
- `insert()`, `insertAssoc()` and `write()` convert those types straight from the rows if all are lists or have the same string keys in
  one order, without PHP references. 20,000 rows of 8 columns: `insert()` 8.2 -> 6.2 ms, `insertAssoc()` 10.7 -> 7.1, 3.1 -> 2.2 MB extra;
  50,000 `DateTime` strings 5.6 -> 4.2 ms (median of 9 pairs, PHP 8.3.6, ClickHouse 26.6.2.81, no compression, x86-64 Xeon @ 2.10GHz).

- Nonempty `Array(Float32)` and `Array(Float64)` reads with contiguous
  fixed-width elements and available nesting depth convert directly to PHP
  floats, using the same bit conversion as scalar reads and retaining the
  per-element memory-limit check and recursive layout fallback. On 8,192
  materialized telemetry rows with 32 single-precision and 32 double-precision
  readings each, query and PHP row conversion took 19.80 instead of 27.70 ms
  (11 alternating process pairs, AMD EPYC 9V74 Linux x86-64, PHP 8.4.28 NTS,
  ClickHouse 26.6.2.81, compression off). Mixed rows including an ID and byte
  and word arrays took 38.26 instead of 46.20 ms; the control without float
  arrays showed no clear change. Returned values and types are unchanged.
- Unformatted `Date`, `Date32`, `DateTime64`, `Time` and `Time64` reads
  use the per-column/element plan for fixed-width storage (including nullable
  values and supported containers), preserving epoch seconds or raw ticks
  and the existing formatted fallback. Selecting four 32-element temporal
  arrays from 8,192 materialized shipment rows used 54.4% less client CPU;
  including a scalar ID and numeric array used 46.2% less (median paired
  reductions, nine alternating pairs, 16 queries per process, PHP 8.4.28,
  ClickHouse 26.6.2.81, compression off, AMD EPYC 9V74 Linux x86-64).
  Formatted and numeric-only controls were noisy; values are unchanged.

## [0.15.3] - 2026-12-24

### Fixed

- A PHP float inserted into a `Decimal` column keeps the digits past its 14th:
  `1234567890123.45` was stored as `1234567890123.4`, and `12345678901234.56`
  as `12345678901235`. Columns whose scale can hold them also store a computed
  float's trailing digits: `0.1 + 0.2` in `Decimal(38,18)` is
  `0.30000000000000004`.
- Floats that PHP prints with an exponent, such as `0.00001` and `1.0e14`, insert
  into `Decimal` columns that can hold them instead of throwing "not a valid
  decimal number".
- `Enum` labels with escapes read and insert as their real text: a quote no
  longer makes the column unsupported, and `\\` reads as one backslash.

### Changed

- Bundle the official C client at commit
  `9684bdd7d12a6a946dae65556f7b7560ca5973cb`.

### Performance

- `insert()` of 100,000 rows with two float prices in `Decimal(18,2)` and `(18,4)`
  took 12.8 ms instead of 71.4 ms (median of 31, PHP 8.3.6, Linux x86-64 Intel
  Xeon @ 2.10GHz). Floats with 16 or 17 digits take about 0.6 us longer each.
- Compressed inserts at the default `max_compression_chunk_size` no longer
  build an uncompressed copy of the block first.

## [0.15.2] - 2026-12-24

### Fixed

- PHP arrays bind to `Array(REAL)`, `Array(SINGLE)`, `Array(Double)` and the
  other float type aliases; the server refused the quoted elements. A float
  bound to a `REAL` or `SINGLE` parameter is sent with 17 digits, as for
  `Float32`.
- A fractional float bound to a `Decimal`, `DateTime64` or `String` parameter is
  sent with the digits `var_export()` prints: `19.99` for `{price:Decimal(10,2)}`
  is 19.99, not 19.98. It had 17 digits, and the server cut those past the scale.
- Numeric connection options, such as `receive_timeout` and `port`, throw for
  a fractional float or numeric string instead of truncating it, so
  `receive_timeout => 0.5` no longer turns the receive timeout off.
- Float inserts into `DateTime64` and `Time64` no longer store some values one
  tick low: `260.816` in a `Time64(3)` column is `00:04:20.816`, not
  `00:04:20.815`. Digits finer than the column's precision are still truncated.

### Performance

- Unsigned integer results above the PHP integer limit reuse the existing
  decimal formatter instead of printf formatting. Selecting 65,536 large
  UInt64 event IDs with `FETCH_COLUMN` took 13.56 ms instead of 22.08 ms
  (Linux x86-64, AMD EPYC 9V74, PHP 8.4.28, ClickHouse 26.6.2.81);
  scalar, nested and stream output is unchanged.
- `selectToStream()` copies unescaped text runs in one append for TSV cells
  and column names. Exporting 65,536 rows with URL and message columns took
  26.56 ms instead of 30.57 ms on Linux x86-64 (ClickHouse 26.6.2.81,
  PHP 8.4.28); output bytes are unchanged.
- Date, Date32, DateTime and DateTime64 string output formats years 0–9999
  directly, and DateTime64 builds the date and fraction without a temporary
  PHP string. This applies to `DATE_AS_STRINGS` and streaming text output;
  returned values and formatting are unchanged. Selecting 65,536 rows with
  four temporal columns as strings took 18.61 ms instead of 34.28 ms.
- Text output for DateTime64 and Time64 at precisions 1–9 writes fractional
  digits directly, preserving exact padding. Selecting 65,536 event rows
  with two fractional timestamp columns as strings took 18.71 ms instead
  of 20.86 ms; TSV export took 26.63 ms instead of 29.38 ms (Linux x86-64
  AMD EPYC 9V74, PHP 8.4.28, ClickHouse 26.6.2.81).
- Materialized ClickHouse rows share column-name keys within each result
  block instead of allocating a copy for every row. This reduces PHP memory
  use for multi-row associative results.
- Decimal32, Decimal64, Decimal128, Int128 and UInt128 result values use
  cheaper digit conversion when the remaining absolute magnitude fits in
  64 bits, preserving their returned strings and decimal scales.
- UUID result conversion writes compact or dashed text directly into the
  PHP string, including nested UUIDs and compact UUIDs in TSV/CSV exports.
  Selecting 65,536 event rows with two UUID columns and a status took
  11.35 → 9.95 ms in compact mode and 11.62 → 9.91 ms with
  `UUID_WITH_DASHES` on Linux x86-64 (AMD EPYC 9V74, PHP 8.4.28,
  ClickHouse 26.6.2.81). Returned bytes are unchanged.
- IPv4 results are formatted directly instead of through `inet_ntop()`; text
  is unchanged. 65,536 rows with two IPv4 columns: `select()` 27.48 → 13.21 ms,
  TSV export 33.63 → 18.15 ms (median of five 300-query medians, Linux x86-64
  Intel Xeon @ 2.10GHz, PHP 8.3.6, ClickHouse 24.8.4.13).
- IPv6 results are formatted directly in glibc `inet_ntop()` text. 65,536 rows,
  two IPv6 columns: `select()` 83.95 → 61.51 ms, TSV export 91.74 → 67.96 ms
  (median of seven 31-query medians, wire mock, Linux x86-64 Xeon @ 2.30GHz).
- Enum reads and integer Enum writes bisect ascending declarations, as ClickHouse
  26.6 sends them. `select()`, 200,000 rows of a 1,000-value Enum16: 311.41 →
  42.05 ms (median of three 21-query medians, Linux x86-64 Xeon @ 2.10GHz).
- Enum names are found by hash when a column has at least 64 cells and 16 names. `insert()` of
  65,536 rows with a 1,000-value Enum16: 140.91 → 7.10 ms; 50-value Enum8: 15.55 → 5.63 ms (median of
  five medians, `async_insert=0`, Linux x86-64 Xeon @ 2.30GHz, PHP 8.3.6, ClickHouse 26.6.2.81).

### For contributors

- The String-buffer trim moved from the local clickhouse-c patch into
  `selectStream()`, the only path that retains decoded blocks. Other result
  paths free each block after converting it and no longer pay for the shrink.
  Test 324 covers the retained size.
- `0003-hostile-server-limits.patch` now ends with a newline and applies with
  `git apply`.
- Updated the bundled ZSTD to 1.6.0, which includes upstream's fix for
  CVE-2026-124851.

## [0.15.1] - 2026-11-22

### Changed

- `receive_timeout` and `send_timeout` now default to 300 seconds, as in
  `clickhouse-client`; 0.14.0 and 0.15.0 waited without limit. Each bounds
  one server packet, or one buffer sent, as a whole, from its first byte to
  its last, instead of each read or write, so a server can no longer stretch
  a packet by trickling bytes. A server that completes one packet every
  `receive_timeout`, Progress included, keeps an operation alive, so long
  queries that report progress still finish. Set either to 0 for no limit.
- The new `operation_timeout` and `operation_timeout_ms` options are the hard
  cap: the total time one operation waits for the server, reading and
  writing. An operation is a query, the start of an insert, one block sent,
  `writeEnd()`, a ping, or a connect. Time spent in callbacks and in
  converting rows does not count, except in `writeEnd()`, which runs no
  callbacks and counts decoding too. The default, 0, sets no limit.
- Destroying a client with an unfinished insert gives the server five
  seconds in total, decoding and writes included, to end the INSERT. The
  five seconds used to apply to each read and write separately.

### Fixed

- A malicious server, or an attacker on an unverified connection, can no
  longer exhaust memory or end the PHP process with a few bytes:
  - A sparse column may leave at most 2^20 rows at their default value, and
    one block's sparse columns may expand at most 64 MiB of such values. A
    75-byte response used to make the client allocate and zero-fill 256 MiB
    and then build a PHP row for each of its 2^28 declared rows, or end the
    request in a `memory_limit` error. ClickHouse 23.8 and later send no
    sparse columns to this client; with an older server, lower
    `max_block_size` if a block exceeds the limits.
  - A block that declares rows but no columns fails. `select()` used to
    build an empty row for each declared row until `memory_limit` ended the
    request.
  - An Array, Map, or geometry cell whose PHP array does not fit
    `memory_limit` ends in PHP's "Allowed memory size exhausted" error before
    PHP allocates it, and conversion stops inside a cell once PHP has
    deferred a `memory_limit` error. On PHP builds with a hard memory limit,
    a 16 MiB Array response used to exit the process with status 137.
  - More than 1,000,000 consecutive packets without rows (Progress, Log,
    ProfileEvents, or empty Data blocks) fail the operation, and more than
    64 consecutive empty compressed frames fail the read. A flood of them
    never makes the client wait, so no timeout ended it. The server sends
    Progress at most every 100 ms by default (`interactive_delay`), so only
    a query that returns no rows for more than about a day reaches the cap.
- Finalizing an insert, in `writeEnd()` or when a client with an unfinished
  insert is destroyed, fails on a Data packet from the server. It used to
  decode and drop each one, so a server sending small Data packets declaring
  many rows kept a destructor running for minutes.
- A Data packet whose block never arrives fails with "connection closed
  before the packet's block". `writeStart()` used to take the missing block
  as the INSERT's schema and return.
- A nested server exception is read with the exception packet that carries
  it. Its bytes used to stay buffered and be read as the response to the
  client's next query.
- Destroying a client after a fatal error interrupted `writeStart()`,
  `insert()`, or `insertFromStream()` before the server sent the INSERT's
  schema closes the connection. It used to send the INSERT's end-of-data
  block to a server that had not accepted the INSERT.

### For contributors

- Updated the bundled LZ4 to 1.11.1 and ZSTD to 1.5.7, and retired the LZ4 empty-dictionary patch that LZ4 1.11.1 makes unnecessary.
- The new local clickhouse-c patch `0003-hostile-server-limits.patch` adds
  the sparse default-row limit, the zero-column check, the end-of-stream
  check for block packets, nested exception reading, and the empty-frame
  limit. Each is documented in `lib/clickhouse-c/LOCAL_PATCHES.md`.
- `tests/_wire_mock.inc` takes a raw response from a file through
  `wire_response_file()`, and `wire_child_php()` builds the command line
  for a child process that is expected to end in a fatal error, and
  `tests/_paced_mock.inc` runs a peer that paces its reply. Tests 314 through
  323 cover the fixes above with scripted peers.

## [0.15.0] - 2026-11-21

### Changed

- Source builds use C11, with no C++ compiler, Abseil, or direct C++ runtime dependency.
- The PHP API, configuration, conversion rules, and buffered `selectStream()` behavior remain unchanged.
- The C backend keeps 0.14.0's fatal-error guarantees. A fatal error in a
  callback, a conversion, a userland stream, or a `memory_limit` error
  anywhere in a ClickHouse method leaves the client usable from shutdown
  functions. As in 0.14.0, a fatal error before `insert()` or
  `insertAssoc()` has sent its block commits none of that call's rows, a `writeStart()` session commits the
  blocks its earlier `write()` calls sent, and `insertFromStream()`
  discards every batch it sent, as it does after a stream read error. Native buffers
  are Zend allocations, so request shutdown reclaims what the fatal error
  skipped. While PHP defers a `memory_limit` error, no method throws.
- Native protocol buffers count against `memory_limit`. When one does not
  fit, the call ends with PHP's "Allowed memory size exhausted" fatal error,
  as in 0.14.0; `selectStream()` still reports it as a catchable
  `ClickHouseException`.
- A retained `selectStream()` result counts in `memory_get_usage()`: about
  77 bytes per row for 100,000 69-byte strings, where 0.14.0 kept the result
  outside PHP's allocator and reported none of it.
- `Decimal256`, which neither backend decodes, fails with "unsupported column
  type: Decimal(76, S)" as soon as its column arrives, including in an empty
  result and an INSERT's schema. 0.14.0 returned a one-row read such as
  `toDecimal256(1.5, 2)` as "1.50", lost sync with the server's stream on
  reads of two or more rows (failing with errors such as "unimplemented 22"),
  and accepted the empty cases.
- Errors that name a column type spell it as the server does, for example
  `Decimal(18, 2)` and `Nothing` where 0.14.0 printed `Decimal(18,2)` and
  `Void`. A JSON column read without
  `output_format_native_write_json_as_string=1` reports "unsupported JSON
  serialization version 0" in place of 0.14.0's wording.

### For contributors

- Replaced clickhouse-cpp with ClickHouse/clickhouse-c at
  `084498e63a8e814d8f8ab9a32b923d7d6c3c7d9f`.
- Retained older-server protocol gates instead of adopting the C client's default ClickHouse 23.3 minimum.
- Retained LZ4 1.9.2 and ZSTD 1.5.5 C sources and their license notices under
  `lib/compression/`.
- The local clickhouse-c patch doubles String read-ahead buffers instead of
  growing them eightfold and trims them once a column is loaded. It also
  rejects a compressed frame whose declared size exceeds what LZ4 or ZSTD can
  produce from its payload, before reserving that size against
  `memory_limit`.
- Tests 276 through 293 come from 0.14.0; the C backend's own tests moved to
  294 through 303. Tests 304 through 307 step `memory_limit` across each
  call's whole footprint, since native buffers make C calls larger than the
  ranges of tests 287 through 291. Tests 308 through 313 cover inserts
  interrupted by fatal errors, `selectToStream()` float spelling, compressed
  frame bounds, the `selectStream()` memory message, and failed reconnects.
- `scripts/differential-decode.sh` compares the C and C++ backends' decoded
  output over a type corpus against one server.

## [0.14.0] - 2026-11-20

### Added

- Prebuilt PHP 8.6 binaries for Linux (glibc x86_64, arm64) and Windows; macOS PHP 8.6 installs build from source.

### Fixed

- A fatal error during a query no longer leaves the client stuck or leaks
  native memory. Affected fatal errors happen inside a row, progress,
  profile, or verbose callback; inside `__toString()` or `jsonSerialize()`
  while `insert()`, `insertAssoc()`, `write()`, or
  `selectWithExternalData()` convert values; inside a userland stream
  wrapper that `insertFromStream()` reads; or on reaching `memory_limit`
  during `select()`, `selectStatement()`, `selectWithExternalData()`,
  `selectStreamCallback()`, or `selectToStream()`, or while a
  `selectStream()` iterator converts rows. Before, every later call on that
  client, such as calls from shutdown functions, threw "Reentrant operation:
  another query is already in progress". A fatal error in `insert()`
  conversion of 200,000 rows also leaked about 5.9 MB. On PHP releases that
  raise the `memory_limit` error immediately (before 8.2.35, 8.3.36, 8.4.27,
  and 8.5.12), a `memory_limit` fatal error while `select()` and the
  streaming readers converted rows leaked up to about 1.9 MB of native result
  data.
- A `memory_limit` fatal error outside row conversion no longer leaks native
  memory. This covers allocations around a query's SQL, bound parameters,
  settings, and query ID; verbose payloads; result, statement, and exception
  objects; `__construct()` option parsing, including option values that
  raise a warning; Nullable cells that `selectToStream()` writes; and the
  rows that `insert()`, `insertAssoc()`, `write()`, `insertFromStream()`,
  and `selectWithExternalData()` convert. Before, each such fatal error
  leaked the call's native state until the process exited: for example
  355 bytes for a `select()` with one typed placeholder, 53 bytes to about
  10 KB for a two-row `insert()` depending on where the limit was reached,
  and the converted block's columns for a `selectStream()` iterator row.
  Measured under LeakSanitizer on PHP 8.3, 8.4, and 8.5 debug builds that
  raise the `memory_limit` error immediately.
- A `memory_limit` fatal error is no longer dropped, with the script
  running on, when `ClickHouseStatement::__construct()`, `offsetSet()`,
  `offsetUnset()`, or `fetchKeyPair()` reaches it inside a ClickHouse
  callback or while a Fiber is suspended inside a ClickHouse method, or when
  `selectStream()` iteration reaches it inside a `selectStreamCallback()`
  callback. That iteration could also return `NULL` or crash.
- `selectStatement()` no longer crashes the process at shutdown after a
  `memory_limit` fatal error while it builds the statement's statistics.
- `selectWithExternalData()` and `selectStream()` iteration no longer inherit
  NULL or nesting-depth state from a conversion that a fatal error, or a
  reentrant call from `__toString()`, left unfinished. Before, `NULL` was
  accepted for a non-Nullable external column and nested results failed with
  "nested-type depth exceeds limit". The state is per thread, so under
  FrankenPHP and other threaded SAPIs it carried into later requests.
- PHP 8.2.35, 8.3.36, 8.4.27, 8.5.12, 8.6.0, and later, which defer the
  `memory_limit` error: `select()`, `selectStatement()`, and
  `selectWithExternalData()` stop converting rows once the result exceeds
  `memory_limit` and report the "Allowed memory size exhausted" fatal error.
  No method throws a `ClickHouseException` while that error is pending, so
  no `catch` block runs before it and PHP reports no second fatal error.
  Before, conversion continued until PHP hit the hard limit and killed the
  process (exit 137 under FrankenPHP).

## [0.13.2] - 2026-10-26

### Fixed

- The 0.13.1 prebuilt Linux and macOS binaries failed on PHP 8.4 releases
  before 8.4.27 and 8.5 releases before 8.5.12: `selectToStream()` ended the
  PHP process with an undefined-symbol error (`smart_str_ferealloc`).
  Prebuilt binaries now compile against the oldest patch release of each
  PHP minor. Source builds were unaffected.

## [0.13.1] - 2026-10-26

### Fixed

- `insertFromStream()` no longer merges rows when a CR-terminated row is
  followed by an empty-first-column CSV or TSV row ending in LF.
- ZTS: `new ClickHouse()` on a request thread other than the loading thread
  segfaulted (FrankenPHP, mod_php worker/event). Reported and fixed by x64vps.

## [0.13.0] - 2026-10-18

### Upgrading from 0.12

- Whole-number Decimal inserts change silently. `7`, `7.0` or `"7"`
  into `Decimal(9,2)` now stores 7.00, as the server does; 0.12 stored 0.07.
  Code that passed pre-scaled integers (`700` meaning 7.00) now stores
  700.00 without any error, 10^S times the intended value. Pass `7` or
  `"7.00"` instead. Values containing a `.` are unaffected.
- The TLS option, placeholder key, and `ssl_*`-without-`ssl` changes under
  Changed throw `ClickHouseException` on affected input instead of changing
  results.

### Security

- With compression enabled, a malicious or compromised server could overflow
  a heap buffer in the client by sending a compressed block whose declared size
  is smaller than the 9-byte frame header. Such blocks now raise
  `ClickHouseException`. Backport of ClickHouse/clickhouse-cpp#566.
- A malicious or compromised server could crash the PHP process through the
  following malformed column metadata or block contents. Each case now raises
  `ClickHouseException`:
  - a `FixedString(0)` column, even in an empty result, or a negative,
    malformed, or out-of-range FixedString width. A failed type parse is no
    longer cached, so repeating the query can't crash either;
  - a type name with surplus closing parentheses or separators, such as
    `UInt8))`, or nested more than 512 levels deep;
  - a wrapper type over an unsupported nested type, such as `Array(5)`,
    `Nullable(DateTime64)` or `LowCardinality(Nullable(5))`;
  - a `FixedString` width whose byte total for the block overflows, inside a
    `Tuple` or `Nullable`;
  - `Array` or `Map` offsets that run backwards or past the nested data. Previously
    `Array(Nothing)` hit a PHP fatal error and other element types came back
    silently truncated;
  - ProfileInfo flag bytes other than 0 or 1;
  - a `LowCardinality(FixedString)` dictionary index outside the dictionary.
- `selectWithExternalData()` column type names longer than 1 MiB or nested
  deeper than 64 levels are rejected before parsing. Previously they could
  overflow the native stack. Malformed short type names such as `))` no
  longer crash.
- A malicious or compromised server could make the client commit gigabytes
  of native memory, outside `memory_limit`, from a packet of a few dozen
  bytes. Three things did this:
  - declaring large row counts, FixedString widths (including a
    `LowCardinality(FixedString(N))` width outside 1..16777215, which on
    32-bit builds could also be truncated and decoded under the wrong
    width), String lengths, Array sizes, or protocol string lengths;
  - with compression enabled, declaring a decompressed size above 1 GiB, the
    server's own limit;
  - sending a deeply nested `LowCardinality(Nullable(...))` type over a wide
    `Tuple`.

  Column bodies, protocol strings, and compressed payloads now grow only as
  their bytes arrive. Oversized frames raise `ClickHouseException`.
- Inserting `Array(Map(...))` values, or `Map` values in ordered-pairs form,
  could cause a use-after-free or an invalid pointer dereference. This
  happened when the map's elements were PHP references and an element's
  `__toString()` reassigned or resized a referenced map, pair, or row during
  conversion. It affected `insert()`, `insertAssoc()`, `write()` and
  `selectWithExternalData()`. Such inserts now use the values as they were
  before the mutation.
- A `{name}` placeholder could change the meaning of the statement around
  it, silently dropping the rest of the statement, filters included. Both
  shapes now throw `ClickHouseException`:
  - a negative value written directly after `-`, as in `0-{n}`, formed a
    `--` comment;
  - a value written after `$`, as in `${t}$`, became part of a `$tag$`
    heredoc delimiter.
- `ssl`, `ssl_skip_verify` and `ssl_use_default_ca` accept only booleans,
  `0`/`1`, the strings `"0"`, `"1"`, `"true"`, `"false"` (case-insensitive),
  or `""` (false). Any other value throws `ClickHouseException`. Previously
  any value PHP treats as true, such as `"false"` or `"no"`, given as
  `ssl_skip_verify` turned off certificate verification, and
  `ssl_use_default_ca => "false"` kept the system CA store.
- `ClickHouse::__construct()` marks its config array
  `#[\SensitiveParameter]`. On PHP 8.2+ with `zend.exception_ignore_args=0`,
  the password no longer appears in exception trace arguments.

### Changed

- `tcp_nodelay`, `tcp_keepalive` and `ping_before_query` follow the same
  strict boolean rule as the `ssl` options.
- Without `ssl => true`, the following settings now throw instead of being
  ignored while the client connects in plaintext: a non-empty `ssl_ca_files`
  or `ssl_ca_directory`, any `ssl_min_protocol_version`, `ssl_skip_verify =>
  true`, and `ssl_use_default_ca => false`. `null`, empty CA paths, and
  booleans left at their default are still accepted, in both TLS and non-TLS
  builds. In non-TLS builds, an invalid boolean reports the boolean error.
- `ssl_ca_directory` must be a string, `false`, or `null`.
- Placeholder array keys containing `:`, `{`, or `}` throw
  `ClickHouseException`, because they collide with `{name:Type}`
  typed-placeholder syntax.
- `connect_timeout` now also bounds the TLS handshake, separately from the
  TCP connect, so a TLS endpoint can take up to twice the timeout.

### Fixed

- Decimal values could come back with another column's scale, and DateTime64
  or Time64 values with another column's precision, when a result arrived in
  more than one block or across consecutive queries. For example, 12.34 came
  back as 0.001234. Release builds were affected; ASan builds usually hid it.
- A TLS peer that accepted the TCP connection but never completed the
  handshake blocked the constructor indefinitely when `receive_timeout` was 0
  (the default), and failover to later `endpoints` never ran. The handshake
  now fails with `ClickHouseException` once `connect_timeout` expires, and
  the next endpoint is tried.
- `selectWithExternalData()` resets the connection when the server rejects
  the external table data. Previously the next `ping()` or `select()` on the
  same client failed, or waited forever with the default `receive_timeout`.
  Session state set with `execute()` (such as `SET` or temporary tables) does
  not survive that reset.
- Redaction in `getLogQueries()` and verbose output now follows the server's
  token boundaries. It could previously expose string literals in four cases:
  - an apostrophe in a double-quoted, backtick, or Unicode-quoted identifier
    or comment;
  - number and tuple-element forms that the server lexes differently;
  - an untyped `{name}` placeholder written against text its value could
    merge with;
  - `$$…$$` / `$tag$…$tag$` heredocs, Unicode-quoted strings, and
    `x''`/`b''` literals, which weren't recognized.

  Redaction work stays bounded. SQL with more than 1,024 distinct heredoc
  tags is redacted from the first heredoc onward.
- With compression enabled, a frame that decompressed to fewer bytes than it
  declared returned zero-filled data, and a frame declaring an original size
  of 0 triggered undefined behaviour. Both now raise `ClickHouseException`,
  and well-formed empty frames are skipped.
- On 32-bit builds, a data block declaring more rows or columns than
  `size_t` can hold was truncated and returned as an empty result. It now
  raises `ClickHouseException`.
- `getServerInfo()` returned stale memory for `version_patch` when the server
  announced a protocol revision below 54401, and kept the previous server's
  timezone, display name, and patch after reconnecting to an older server.
- `DATE_AS_STRINGS` and `selectToStream()` format `DateTime64(0)` values at
  the Int64 limits correctly instead of printing a wrong year and hour.
- IPv4 and IPv6 inserts reject text containing a NUL byte instead of storing
  the address before it.
- Decimal inserts reject malformed text (`1.2345x`, `-`, `.`, empty) instead
  of storing a truncated value or zero.
- `Array(Nullable(String))` inserts no longer store `""` for an element that
  a `__toString()` nulls during conversion.
- Inserts built from a copy of `$GLOBALS` no longer crash on PHP 7.4 and 8.0.
- A failed `Map` insert in ordered-pairs form no longer leaks memory.
- `compression`, `ssl_min_protocol_version`, `ssl_ca_files` and
  `ssl_ca_directory` reject values containing NUL bytes, which were
  previously cut short and accepted.
- The `host` connection option rejects NUL bytes instead of connecting to,
  and verifying, the text before the NUL.
- A missing or unreadable CA file reports its path and the OS reason instead
  of `Unknown SSL error`.
- Reject malformed server packets before callbacks, rotate endpoints within
  bounded retries, and validate UInt64/IPv4 and associative map-key inputs.

### Performance

- `selectStream()` and `selectStreamCallback()` rows are pre-sized with
  `array_init_size`, matching `select()` and avoiding hash-table rehashing
  on wide results.

## [0.12.1] - 2026-09-04

### Fixed

- Date, Date32, and DateTime reads and inserts no longer narrow through 32-bit `time_t`: epoch values are carried as `int64` end to end, so out-of-2038 values round-trip on 32-bit PHP instead of truncating, and valid `Date32` bounds (`1900-01-01` .. `2299-12-31`) are accepted instead of rejected.
- Tests `086` / `090` / `159` / `185` branch their 64-bit-only expectations on `PHP_INT_SIZE`, and the x86 Windows lane requires `209` (which needs no server), so 32-bit coverage executes in CI instead of shipping unexercised.

## [0.12.0] - 2026-09-04

### Added

- `password` is accepted as an alias for the `passwd` connection option.
- Backtick-quoted identifier segments are accepted in validated table/column paths and quoted into generated `INSERT` SQL.
- Returning `false` from a `selectStreamCallback()` callback stops the stream cleanly.

### Changed

- `ClickHouseStatement::__construct()` is public but throwing: direct construction raises `ClickHouseException` instead of an Engine `Error`.
- The `setVerbose()` signature is narrowed to `bool|callable|null`, matching the runtime contract.
- Streaming/insert recovery clears PHP insert state before reconnect attempts and only on demonstrated recovery; reset and `USE`-reapply failures are recorded in the query log.
- Endpoint rotation and retry trigger on any client `Error`, including TLS verification failures, not only transport errors.
- `insertFromStream()` `*WithNames` variants verify the header row against `$columns` and throw on mismatch; blank lines are skipped uniformly.
- `ssl_*` options are validated even when TLS is off; unknown keys and material on non-TLS builds are rejected.
- Database names are validated at construction and in `setDatabase()`; `db.table` splits on the last dot and rejects residual dots.
- Settings and placeholder scalars reject arrays and resources instead of coercing them to strings; objects keep coercing via `__toString`.
- The query log and verbose traces redact single-quoted SQL literals; only exception text was sanitized before.
- Server `JSON` cells above 16 MiB are rejected before decoding.
- `Map` reads reject key/value count mismatch in both directions.
- Hot-path speedups measured on 200k-row probes: inserts with temporal/string/IP columns about 19% faster, IPv4 selects about 12% faster, numeric `selectToStream` 5-10% faster.

### Fixed

- Inserting an invalid raw JSON string into a `JSON` column no longer runs a destructor over uninitialized stack memory on PHP below 8.3; it throws cleanly on every supported PHP version.
- Inserting a PHP array or resource into a `String`, `FixedString`, `LowCardinality`, or IP column throws instead of silently storing `"Array"` or `"Resource id #N"`. Objects with `__toString()` remain accepted.
- A `ssl_ca_files` config value that is neither a string nor an array is rejected at construction instead of being silently ignored.
- `resetConnection()` during an outage no longer wedges the handle with a misleading "insert in progress" error.
- The export buffer no longer leaks when the destination stream closes mid-query.
- User `JsonSerializable`/`__toString` exceptions during `JSON` inserts surface intact instead of being replaced by generic decode errors.
- `ssl_ca_files` array elements must be strings instead of being silently coerced.

### Documentation

- `selectToStream()` documents its `FixedString` trailing-NUL trim; the placeholder docs note that `{name}` / `{name:Type}` are matched anywhere in the SQL text, including inside string literals.

## [0.11.0] - 2026-07-27

### Added

- `ClickHouse::MAP_AS_PAIRS` provides a lossless `Map` representation as ordered `[key, value]` pairs. Default associative decoding rejects a `Map` whose entries would collapse onto the same PHP array key instead of silently dropping one.
- Generic release archives are built on Ubuntu 22.04 for a GLIBC 2.35 ceiling, macOS binaries target macOS 12, and both lanes inspect the built binary metadata.

### Changed

- Benchmark results now use `Memory` tables, exclude setup/reset/warm-up, rotate client order, and report medians from four runs. The dataset varies per row instead of repeating one row, and an untimed row-count gate rejects a run where either client read back nothing.
- On 32-bit PHP, protocol integers that do not fit `zend_long` are returned as decimal strings instead of wrapping.
- A `compression` setting of `2` now selects ZSTD. It was silently downgraded to LZ4. The option accepts `0`/`1`/`2`, `"none"`/`"lz4"`/`"zstd"`, and bool, and throws on anything else.
- `Bool` inserts accept only `true`/`false`, `0`/`1`, and the strings `"true"`/`"false"`/`"0"`/`"1"`. The string `"false"` previously stored `true`.
- Binding a PHP array to a `Map`, `Tuple`, or other composite typed parameter throws instead of emitting a malformed array literal. `Array(...)` parameters are capped at 32 levels of nesting.
- Connection options (`retry_count`, the timeout family, `tcp_keepalive_*`, `max_compression_chunk_size`) reject values too wide for the native option they feed.
- `Float32` reads return the exact value the server sent. The previous `%.6g` round-trip dropped significant digits, reading `toFloat32(123456789)` back as `123457000`. Values now print with their full binary expansion, so `toFloat32(0.55)` is `0.550000011920929`.
- Inserting a `Float32` or `Float64` value outside the column's range now throws instead of storing `±INF`.
- `Map` reads no longer accept a key that would collide with another entry once mapped into a PHP array; keys that do not collide keep the type they had in 0.10.0 (a canonical decimal string still becomes an integer key).

### Fixed

- On 32-bit PHP, DateTime/Date32 reads and query statistics preserve values above `zend_long` as decimal strings instead of wrapping negative.
- Reentrant callbacks can no longer invalidate the outer endpoint, TLS CA-file, placeholder, insert, external-data, or streaming-write arrays while native code is iterating them.
- `Date`, `Date32`, and `DateTime64` accept string timestamps before 1970, and reject invalid calendar dates such as `1900-02-29` that were previously normalised to a different day.
- `ClickHouseStatement` participates in cycle collection, so a statement holding an object cell no longer leaks its rows until request shutdown.
- The module declares its `json` dependency, so loading `clickhouse` before `json` no longer registers `ClickHouseStatement` against a null `JsonSerializable`.
- `writeStart()` recovers the connection when installing insert state fails after the server has already opened the insert.
- Abandoning a streaming insert against a dead peer no longer blocks teardown indefinitely when `receive_timeout` is `0`.
- `Time` and `Time64` render their minimum representable values instead of relying on undefined signed negation.
- `selectStream()` and `selectToStream()` emit the same verbose start, block, and finish lifecycle as the other select entry points.
- Query logs and verbose events retain the placeholder SQL template instead of recording substituted literals.
- `writeEnd()` rejects surplus arguments.
- Streaming result memory checks account for retained native column payload sizes instead of relying only on a per-cell estimate.
- The legacy-name guard scans its full intended shell-script surface, and its only exception is the guard's own compatibility literals. It now also covers `config.w32`, `*.c`, `*.cc` and `*.yaml`.
- `Map` decoding no longer produces a PHP array with duplicate keys. The duplicate check used `zend_hash_str_add_new()`, which skips the existence test and appends a second bucket under the same key rather than reporting the collision.
- `selectStream()` no longer fails on a result carrying an untyped `NULL` column (`SELECT NULL`, a `NULL`-padded `UNION` arm) when `memory_limit` is set, which is every php-fpm default.
- A failed TLS handshake no longer leaks the peer certificate and its chain (~4.4 KB per rejected connection).
- Endpoint failover now continues past a peer whose TLS certificate fails verification, not only past a malformed native handshake.
- The vendored destructor teardown guard is recorded in `patches/upstream/`, and CI fails if any hand-edit under `lib/clickhouse-cpp/` lacks a patch file or a `LOCAL_PATCHES.md` entry.
- The PHPT summary gate fails on reported failures and on warned tests, instead of relying only on `run-tests.php`'s exit status.
- Release binaries are inspected for their GLIBC ceiling before the artifact is uploaded, and the report now covers `GLIBCXX` / `CXXABI` as well.

## [0.10.0] - 2026-07-09

### Added

- `selectStatement()` accepts an optional trailing `$fetch_mode` argument. Only the value-shaping flags apply (`DATE_AS_STRINGS`, `JSON_AS_ARRAY` / `JSON_AS_OBJECT`, `UUID_WITH_DASHES`, `FIXEDSTRING_BINARY`); the row-shape flags (`FETCH_ONE` / `FETCH_KEY_PAIR` / `FETCH_COLUMN`) are ignored, since a statement always materializes full rows for array and iterator access.

### Fixed

- Inserting a PHP `null` into a non-Nullable `JSON` column now throws instead of silently storing the empty object `{}`; a non-Nullable `Decimal` column likewise rejects `null` instead of storing `0`. The `Nullable(JSON)` and `Nullable(Decimal)` variants still accept `null`.
- Value-shaping fetch flags (`DATE_AS_STRINGS`, `UUID_WITH_DASHES`, `FIXEDSTRING_BINARY`, `JSON_AS_*`) now apply to values nested inside `Array` and `Tuple` columns, not only to top-level cells. A `select(..., DATE_AS_STRINGS)` over an `Array(Date)` returns date strings, matching a top-level `Date`.
- A clean server error (bad SQL, missing table) no longer reconnects and discards session-scoped state such as temporary tables and session-level `SET` settings. This holds on every query and stream entry point (`select`, `selectStatement`, `execute`, `selectWithExternalData`, `selectStream`, `selectStreamCallback`, `selectToStream`). Transport faults and callback / OnData aborts still reset the connection to recover a dirty wire.
- A reentrant insert on a second client no longer inherits the first client's relaxed null handling and silently coerces `null` to `0` / `""`. This happens when a value's `__toString()` / `jsonSerialize()` runs during a `Nullable` insert build on the first client.
- A `JsonSerializable::jsonSerialize()` that throws during a `JSON` insert now surfaces the original exception type and message instead of a generic "failed to encode value to JSON" wrapper.
- Numeric `Array(Int* | UInt* | Float* | Decimal* | Bool)` typed query parameters reject a non-numeric string or `Stringable`-object element (e.g. `"1,2,3"`) instead of splicing it raw into the SQL array literal, where it would corrupt element arity or inject punctuation. Only `int` / `float` / `bool` elements, which the extension formats itself, skip the numeric-literal gate.
- Reading a value that throws partway through building a nested `Array` or `Tuple` (for example the nested-type depth cap firing) no longer leaks the partially-built array.
- `DATE_AS_STRINGS` date formatting on the read path uses the reentrant `gmtime_r` with a failure check, matching the write path, rather than the shared-state `gmtime`.
- `insertFromStream()` rejects a `batch_rows` above 10,000,000 (large enough to buffer the whole stream in memory and defeat batching) in addition to the existing lower-bound check.
- The external-table build and row-iterator `current()` error paths route through the central error sanitizer (query-marker stripping and length cap) instead of throwing the raw library message.
- A throwing `__toString()` on the `host` config value passed to the constructor now surfaces as a PHP exception instead of aborting the process (the value was coerced ahead of the constructor's C++ try block).
- Out-of-range date/time inserts are rejected instead of silently wrapping: `Date` (1970-01-01 .. 2149-06-06), `Date32` (1900-01-01 .. 2299-12-31), and `DateTime` (1970-01-01 .. 2106-02-07) now range-check the epoch before clickhouse-cpp narrows it into the column storage, and the `DateTime64` string path guards its tick multiply against `int64` overflow (matching the integer path). Previously `Date "3000-01-01"` stored `2102-11-05` and `DateTime "1960-..."` wrapped to 2096.
- `Decimal` inserts reject a value that exceeds the column's precision or has more fractional digits than its scale, instead of silently storing a truncated or over-range value that the server's own `VALUES` parser would reject (`Decimal(5,2)` no longer accepts `1000.00`).
- `Array(String)` (and other quoted-element array) typed query parameters now round-trip single quotes and backslashes correctly. The array literal is sent as a bound parameter whose reader treats backslashes literally and closes an element on the first quote, so quotes are doubled (SQL style) and backslashes left literal; the previous scheme rejected `"it's"` and doubled `"c\d"`.
- A typed-parameter parse error no longer leaks the bound value: ClickHouse's `Value <X> cannot be parsed as <Type>` message has the value fragment redacted, closing the gap the SQL-fragment sanitizer left (the value precedes any SQL marker).
- `ClickHouseRowIterator` methods (`rewind`, `valid`, `current`, `key`, `next`, `count`) reject surplus arguments instead of silently ignoring them (a fatal arginfo/zpp mismatch on debug builds).
- `insertFromStream()` no longer reconnects and drops session state (temporary tables, `SET`) when a validation error occurs on a parsed-but-unflushed row: the recovery reset is now keyed on whether a data block was actually transmitted, not on the parsed-row count.
- UUID string inserts accept only the two canonical forms (32 hex digits, or the `8-4-4-4-12` dashed form) and reject misplaced dashes instead of silently canonicalizing malformed text.
- A `Map` read that throws on an unsupported inner value type (e.g. `Map(String, Date)`) no longer leaks the partially-built result array.
- API documentation: corrected the version brand, the `DateTime64` write-unit note (an integer is whole seconds scaled to the column precision, not raw ticks), the missing `FIXEDSTRING_BINARY` fetch-mode row, and the `setDatabase()` note (it reconnects with a new default database rather than issuing a session `USE`, so session temp tables / `SET` do not carry over).

## [0.9.0] - 2026-07-03

### Added

- `ClickHouse::UUID_WITH_DASHES` fetch flag renders `UUID` cells (standalone columns and `Map` keys/values) as the hyphenated canonical form instead of bare 32-char hex. Applies to `select`, `selectStream`, and `selectStreamCallback`.
- `ClickHouse::FIXEDSTRING_BINARY` fetch flag returns `FixedString` values at their full declared width, preserving trailing NUL bytes, instead of trimming them. Use it for binary payloads (IPv6, hash digests, packed structs) that legitimately end in NUL. Applies to standalone and `LowCardinality(FixedString)` reads.

### Changed

- `Map(UUID, …)` keys and `Map(…, UUID)` values read back as bare 32-char hex by default, matching standalone `UUID` columns; they previously rendered hyphenated. Pass `ClickHouse::UUID_WITH_DASHES` for the canonical dashed form.

### Performance

- Integer, float, and `String` result decoding uses a static cast instead of a per-cell `dynamic_pointer_cast`, which callgrind put at ~18% of `Int64` decode instructions. Wide integer `SELECT`s decode ~25% faster, mixed wide rows ~20%, `String` ~12%. Version-fragile types (`IPv4` / `IPv6` / `FixedString`, geo, `Enum`, nested) keep the checked cast.
- `selectStatement()` skips the second, position-keyed copy of every row when all column names are distinct, roughly halving decode time for wide results. Duplicate column names (`SELECT number, number`) still get the positional copy.
- Result rows and nested `Array` / `Tuple` / `Map` / `Point` values are pre-sized with `array_init_size`, avoiding hash-table rehashing while decoding wide rows and large nested values.
- Numeric insert columns (every `Int` / `UInt` width and `Float32` / `Float64`) build straight from the row-major input without a temporary per-column PHP array. Insert throughput improves roughly 30–44% for numeric-heavy rows and ~10% for mixed rows across `insert()`, `insertAssoc()`, external tables, and streaming `write()`. `String`, `UUID`, `Decimal`, date-from-string, `Enum`, and composite columns keep the transpose path because their coercion can call `__toString`.

### Fixed

- `Time` inserts reject a value outside the int32 range instead of silently truncating it.
- `Decimal` inserts reject a non-scalar value (array / object) with a clear exception instead of stringifying it to `"Array"` and failing server-side.
- `FixedString` inserts reject a value longer than the declared width client-side instead of relying on an opaque server protocol error.
- `config.w32` fails hard when `--enable-clickhouse-openssl` is set but OpenSSL is missing, instead of warning and silently building without TLS (matching `config.m4`).
- A server-supplied column type whose metadata doesn't match its declared type code throws a clear exception across the create / insert / read paths instead of dereferencing null; hardens the wrapper against a malicious or proxied server.
- The constructor reports an allocation failure while assembling connection options as a `ClickHouseException` instead of letting the C++ exception escape and abort the process.
- Verbose tracing (`setVerbose`) no longer discards a query exception that was already pending when a trace event fires; only an exception raised while encoding the trace payload itself is swallowed.
- The verbose `server_exception` event runs its message through the same sanitizer as the thrown exception, so a trace sink no longer receives the executing SQL (and any bound literals) that the `ClickHouseException` message strips.
- `ping()` during an open streaming insert (`writeStart` before `writeEnd`) is rejected with the standard "insert operation is now in progress" message instead of surfacing the vendored client's cryptic error; the insert stays intact and completable.
- `selectStream()` / `selectStreamCallback()` detach their result callbacks from the local `Query` before it unwinds, matching `select()`; this prevents the vendored client from retaining a closure over freed stack storage.

## [0.8.8] - 2026-06-20

### Added

- `JSON` column read and write. Inserts take a PHP array/object (encoded) or a raw JSON string; reads return the JSON string, or decode with `ClickHouse::JSON_AS_ARRAY` / `JSON_AS_OBJECT`. Reads need `output_format_native_write_json_as_string=1` on the session.
- `Bool` column read and write (reads as a PHP bool; writes take a bool or int).
- `IPv4` and `IPv6` writes (both were read-only); `IPv4` also accepts an integer matching ClickHouse `toIPv4()`. Both support `Nullable`.
- `Array(Tuple(...))` writes; top-level `Tuple` already worked, nested in an `Array` it previously threw.
- `selectStream()` and `selectStreamCallback()` take a trailing `fetch_mode`, so `DATE_AS_STRINGS` / `JSON_AS_ARRAY` / `JSON_AS_OBJECT` apply on the streaming reads too.

### Changed

- `Array(scalar)` inserts reuse one element column across rows again (a per-row-allocation regression from `Array(Tuple)` support); fresh-per-row now applies only to `Tuple` elements.
- A streaming insert that is abandoned or interrupted finalizes whatever the server accepted instead of reconnecting to discard. Inserts are not transactional, so use insert deduplication if you need exactly-once.

### Fixed

- `__construct()` rejects a re-run on an already-built object before touching any property, instead of overwriting config and then throwing.
- A throwing `__toString()` on an insert cell surfaces its exception and aborts the insert cleanly, instead of committing an empty value with the exception left pending.
- By-reference values dereference consistently across the type, settings, and config paths; a by-ref `null` in `Array(Nullable(T))` / `LowCardinality(Nullable(String))` no longer silently stores `0` / `""`, and a by-ref config value (e.g. `['compression' => &$x]`) is no longer mishandled.
- A nested array element in a `{placeholder}` list is rejected instead of stringifying to the bogus identifier `Array`.
- `isExists()` compares its arguments as string literals, so special-character table names work; injection stays neutralized by escaping.
- `selectStream()` and `selectStreamCallback()` ignore result-shape flags (`FETCH_ONE` / `FETCH_KEY_PAIR` / `FETCH_COLUMN`) per row instead of corrupting the row (`FETCH_ONE` previously fataled the iterator).
- `selectToStream()` resumes a short write instead of aborting the export.
- `DateTime64` / `Time64` reject a lossy float at precision 7+, cap insert precision at 9, and bound the seconds-to-ticks and float-to-int64 conversions against overflow/UB.
- `IPv4` inserts accept an integral float, consistent with the integer columns.
- `config.m4` validates `openssl/ssl.h` and `ssl` / `crypto` when `--enable-clickhouse-openssl` is set, failing clearly instead of an opaque missing-header error (matching `config.w32`).

### Security

- Bounded the server-declared `Decimal` scale on the read path; a scale above 38 drove an in-place format past a 64-byte stack buffer, a stack smash triggerable by a hostile/MITM server or a `Decimal256` column.

## [0.8.7] - 2026-06-11

### Fixed

- PHP 8.3 Windows builds: the vendored `clickhouse-cpp` 2.6.2 `VariantIndex`
  trait constructed a `std::variant` inside a constexpr template argument,
  which MSVC 14.29 (Visual Studio 2019, the PHP 8.3 Windows toolset) rejects
  (`C2440`). It is now computed with a `std::is_same_v` fold that compiles
  identically across GCC, Clang, and both MSVC toolsets, restoring the PHP 8.3
  Windows DLLs that 0.8.6 shipped without.

### Changed

- CI: the pre-tag Windows gate now builds PHP 8.3/8.4/8.5, mirroring the
  release Windows matrix, so a toolset-specific compile break blocks the
  release instead of surfacing only after the tag is published.

## [0.8.6] - 2026-06-11

### Changed

- Vendored `clickhouse-cpp` bumped from v2.6.1 to v2.6.2.
- The `memcpy(NULL, 0)` UBSan guard in `ColumnString::AppendUnsafe` (empty `string_view`) is no longer carried as a local patch; it is now upstream.
- The remaining five local patches were re-applied (one required adaptation for the `inserting_` → `state_` refactor). See `lib/clickhouse-cpp/LOCAL_PATCHES.md` for the current list and notes on which changes are good candidates to propose upstream.

### Fixed

- `clone` of `ClickHouse` / `ClickHouseRowIterator` corrupted the heap; cloning
  now throws `Error`, matching `ClickHouseStatement`.
- Iterating a `ClickHouseStatement` after `toArray()` / `jsonSerialize()`
  aborted debug builds and moved the array cursor the caller's copy observes;
  iteration now uses a per-object cursor.
- `insert()`, `insertAssoc()`, `write()`, and `insertFromStream()` rejected
  rows, cells, and column names left as references by `foreach (... as &$x)`.
- A `ClickHouse` whose progress/profile/verbose callback captures the client is
  now reclaimed by the cycle collector (added a `get_gc` handler); previously
  the object and its connection leaked until request shutdown.
- A progress/profile/verbose callback that unregisters or replaces itself
  mid-call no longer frees the executing callable; the callable is pinned for
  the duration of the call.
- `selectToStream()` re-resolves the destination stream on each block flush, so
  a callback that `fclose()`s it raises a clean exception instead of writing
  through a dangling pointer.
- `setDatabase()` now rebuilds the connection with the new default database, so
  the switch survives reconnects (explicit `resetConnection()` and the native
  client's internal ping-before-query retry) instead of silently reverting to
  the constructor database.
- `fetchOne()` returns the full row for a multi-column result whose columns
  share a name (e.g. `SELECT a, a`) instead of unwrapping it to a scalar.
- `fetchKeyPair()` and `select(..., FETCH_KEY_PAIR)` reject a composite
  (Array/Tuple/Map) key column instead of collapsing every row onto `"Array"`.
- `Int128` / `UInt128` string inserts reject out-of-range values instead of
  silently wrapping (the 128-bit overflow check now runs before the multiply).
- `insertFromStream()` errors on an interior blank line instead of silently
  merging it with the next row, rejects a blank line before a `*WithNames`
  header, and decodes ClickHouse TabSeparated escapes (`\'`, `\b`, `\f`, and
  unknown `\c` → `c`) correctly.
- `selectWithExternalData()` accepts external-table entries left as references
  by `foreach (... as &$e)`.
- Per-call settings (`select`/`insert`/`execute`/`writeStart`) reject empty and
  non-string keys, matching `setSettings()`; an empty key previously desynced
  the native-protocol settings section.
- Malformed `endpoints` config (a key typo, a non-array entry, a null host)
  throws instead of silently connecting to `127.0.0.1:9000`.
- Server error messages strip the trailing SQL fragment case-insensitively, so
  a bound literal echoed in ClickHouse 26.x's lowercase `while executing ...`
  suffix no longer leaks into the message or the query log.
- `ClickHouseException::getServerCode()` / `getServerName()` / `getQueryId()`
  dereference a property held as a reference and read into caller-owned storage
  (no dangling read when a subclass routes the property through `__get`).
- `getServerInfo()`, `getCurrentEndpoint()`, `getStatistics()`,
  `getLogQueries()`, `ping()`, and `resetConnection()` enforce zero-argument
  arity (`ArgumentCountError` instead of a silently-ignored argument, or an
  arginfo/zpp fatal on debug builds).
- `insert()` no longer crashes when a row passed by reference is reassigned to
  a non-array mid-conversion (e.g. by a cell's `__toString`); the per-row build
  rechecks the value is still an array and throws `ClickHouseException`.
- `insertFromStream()` tolerates a trailing blank line terminated by CRLF
  instead of materializing it as a spurious zero-column row and failing the
  row-width check.
- Server-side typed placeholder values passed by reference are dereferenced: a
  by-ref `null` now reaches the server NULL sentinel instead of an empty string,
  and a by-ref array is formatted as a list instead of stringified.
- Placeholder arrays reject an empty-string key up front instead of falling
  through to a confusing "does not appear in the SQL" error or building a
  nameless server parameter.
- `endpoints` config no longer injects a phantom `127.0.0.1:port` endpoint
  (from the default `host` property) ahead of the supplied list when `host` is
  left unset; the endpoints list is authoritative.
- `write([])` is a no-op that leaves the open streaming insert intact, instead
  of throwing and tearing down the connection (discarding already-sent blocks)
  whenever a prior `write()` had marked the session dirty.
- `selectStreamCallback()` emits the same `select_start` / `data_block` /
  `select_finish` verbose events as `select()`; previously a verbose sink saw
  nothing for streamed reads.
- `DateTime64` and `Time64` render negative (pre-epoch / sub-second) values with
  floor semantics: `DateTime64(-0.5)` is `1969-12-31 23:59:59.5` (not
  `1970-01-01 00:00:00.5`), and `Time64(-0.5)` keeps its leading `-`.
- Server error sanitization cuts at the earliest SQL marker rather than the
  first one checked, closing a gap where a bound literal between two markers
  could leak into the message.
- A failed empty-insert close (`EndInsert()` itself throwing on the healthy-wire
  recovery path in `insert()` / `insertFromStream()`) now falls back to a
  connection reset instead of leaving the native client wedged in inserting
  state.
- Reading a `Map` column no longer leaves the result row holding a freed array:
  an erroneous `Z_DELREF` after the row array took ownership of the map could
  free it early, crashing (heap-use-after-free) when the row was later iterated,
  `json_encode`d, or otherwise destroyed.

## [0.8.5] - 2026-05-11

### Added

- `insertFromStream($table, $columns, $stream, $format, $batch_rows, $query_id, $settings)`
  stream-parses a TSV or CSV file (or any readable PHP stream resource)
  and INSERTs rows in batches of `$batch_rows` (default 10000) without
  materializing the full file in PHP memory. The parser is C++ and
  handles TSV escapes (`\\`, `\t`, `\n`, `\r`, `\0`) and RFC 4180 CSV
  quoting (embedded `"`, `,`, CRLF, doubled `""`). Literal `\N` is the
  NULL marker in both formats; empty CSV cells stay as empty strings.
  `*WithNames` variants discard the first input row. Returns rows
  inserted. Same recovery semantics as `insert()` / `writeStart()`: a
  mid-stream throw resets the native client so the handle stays
  usable. Smoke test: 100k single-block-shaped rows insert in ~140ms
  on a local Memory-engine table.
- 4 new PHPTs (103–106) cover the TSV happy path with header skipping
  and escape decoding, CSV quoting / embedded commas / `""` / CRLF
  rows / multi-line cells, NULL parsing in both formats plus batch
  boundary correctness with `batch_rows=10`, and the rejection
  surface (bad format, non-stream zval, zero batch, empty columns,
  row-too-wide, unterminated quoted CSV cell, handle remains usable
  after each rejection).
- `selectToStream($sql, $params, $stream, $format, $query_id, $settings)`
  writes SELECT rows directly to a PHP stream resource (`fopen` /
  `php://memory` / `php://stdout` / any writable stream) in
  `TabSeparated`, `TabSeparatedWithNames`, `CSV`, or `CSVWithNames`
  format. Returns rows written. Cells are formatted block-by-block in
  C++ from native column data and flushed without per-row PHP array
  assembly or userland callbacks, so large exports run faster than
  `selectStream` + manual `fwrite`. Dates
  always emit as ISO strings; Decimal / Int128 / UInt128 as decimal
  strings; NULL renders as `\N` in TSV and as an empty cell in CSV.
  Nullable and LowCardinality wrappers around supported scalars are
  fine; Array, Tuple, Map, and geometry columns throw
  `ClickHouseException` because text formats can't represent them
  unambiguously. Mid-stream errors `ResetConnection()` the handle to keep it
  usable, mirroring the existing recovery in `insert()` / `writeStart()`.
- 5 new PHPTs (098–102) cover TSV happy path with escape characters,
  CSV RFC-4180 quoting (embedded `"`, `,`, `\n`, `\r`), `WithNames`
  header emission (including the empty-result-still-emits-header
  case), Nullable rendering, and the rejection surface (bad format,
  non-stream argument, unsupported column types).
- `selectWithExternalData($sql, $externals, ...)` sends one or more
  named in-memory tables alongside a SELECT (ClickHouse "external
  data" feature). Lets the query body reference the externals by name
  (`WHERE id IN ext_ids`) instead of materializing a huge literal `IN
  (...)` list. Each external is `['name' => ..., 'columns' => ['col'
  => 'Type', ...], 'rows' => [[...], ...]]`; multiple externals per
  call supported. Per-call `params`, `fetch_mode`, `query_id`, and
  `settings` flow through identically to `select()`. Vendored
  `clickhouse-cpp` patched with a `SelectWithExternalData(const
  Query&, const ExternalTables&)` overload so settings + query_id
  propagate (see `lib/clickhouse-cpp/LOCAL_PATCHES.md`).
- 3 new PHPTs (095–097) cover the basic IN-clause path, multiple
  externals with mixed column types (`String`, `Date`, `Nullable`,
  multi-column lookup pairs), and the malformed-input rejection
  surface (empty externals, missing/wrong keys, bad identifier,
  unsupported type, row width mismatch, recovery after rejection).

### Changed

- `insertFromStream` CSV parsing is RFC 4180-strict: any byte other
  than `,` / CR / LF / `""` after a closing quote throws. A
  quoted-empty cell at EOF without a trailing newline still flushes
  the row.
- `insertFromStream` TSV parsing follows ClickHouse: `\N` is a
  whole-cell NULL marker, trailing bytes after it throw, and `\\N`
  decodes to the literal two-character string.
- `insertFromStream` rejects NULL for a non-Nullable target column up
  front, naming the column. Nullable and
  `LowCardinality(Nullable(...))` columns accept it.
- `selectWithExternalData` rejects an external table with no rows.
  The native protocol treats an empty block as end-of-stream, so the
  server would otherwise report the table as missing.
- `insertFromStream` stream read errors throw and reset the
  connection, so rows enqueued before the failure are discarded
  instead of committed.
- TSV escapes split across a `php_stream_read` chunk boundary (a `\`
  at byte 65 535) now decode correctly.
- Internal: parser buffers are pre-sized, string cells skip a
  redundant `zend_string` copy in `appendCellForStream`, and
  `StreamOutFormat` / `InsertStreamFormat` merged into one
  `StreamFormat` enum with a single parse helper.

## [0.8.1] - 2026-05-01

Hardening release for inserts, streaming writes, and type conversion.
A server-side rejection at any insert stage (BeginInsert,
SendInsertBlock, EndInsert) now recovers the native client, so a
thrown insert no longer wedges the handle with "cannot execute query
while inserting". Map, narrow-int, UInt64, Int128/UInt128, and
date/time inputs use strict full-consumption parsers; placeholders,
hex literals, enums, and Nullable inserts validate up front instead
of silently coercing. Insert and write batches no longer build a
full column-major PHP matrix, so peak intermediate PHP memory drops
from N_rows × N_cols to one column at a time.

### Added

- UInt64 inserts accept decimal and hex strings above
  `ZEND_LONG_MAX` on both the scalar and `Map(*, UInt64)` paths
  via a shared `strict_zval_u64` parser. Reads continue to surface
  upper-half values as decimal strings.
- 23 new PHPTs (072–094) pinning the new safety surfaces:
  insert/write shape validation, UInt64 string round-trip,
  server-side `EndInsert`/`BeginInsert` recovery, destructor
  rollback, partial-commit abort, enum range/Nullable rejection,
  single-token placeholder enforcement, Map narrow-int bounds,
  DateTime64 fractional validation, `insertAssoc` key-set drift.

### Changed

- `insert()` and `write()` build native ClickHouse columns one at
  a time directly from the user's row-major input. The previous
  path materialized a full column-major PHP zval matrix before
  building.
- `insertAssoc()` no longer makes a positional PHP copy of input
  rows; the column gatherer reads each column directly from the
  original associative rows. Key validation now uses
  `zend_hash_exists` against the first row's HashTable instead of
  allocating an `std::string` for every row key.
- `require.php` floor raised to `>=7.4` to match the CI matrix
  (PHP 7.1–7.3 were never tested).

### Fixed

- `BeginInsert`, `SendInsertBlock`, and `EndInsert` exceptions
  reset the native connection before rethrowing, so the same
  handle stays usable. Previously a server-side rejection
  (missing table, bad column, CHECK constraint, schema drift)
  left the vendored client's `inserting_` flag set; subsequent
  `select`/`execute` on the same handle threw "cannot execute
  query while inserting" until manual `resetConnection()`.
- Destructor cleanup mirrors the dirty/clean recovery split: an
  in-flight streaming insert with sent blocks is dropped via
  `ResetConnection` on `unset()` rather than committed via
  `EndInsert`. Clean sessions still `EndInsert`. Avoids partial
  commit on script bailout.
- `write()` rejects rows narrower or wider than the `writeStart`
  column count instead of silently sending a truncated block. The
  previous path took the first row's element count as
  authoritative, so a row like `[1]` against
  `writeStart(t, ['a','b'])` landed `1` into column `a` with `b`
  defaulted server-side.
- `insert()` rejects rows with extra positional or named cells
  instead of silently dropping them. A row like `[1, 99]` against
  a single-column table previously landed as `1` with `99` lost.
- A failed later `write()` no longer commits previously sent
  blocks. The catch path tracks whether any block has been sent
  in the current `writeStart()` session and chooses
  `ResetConnection` (discard) over `EndInsert` (commit) on a
  dirty session.
- `insertAssoc()` rejects integer-keyed later rows and any
  key-set drift from the first row. The first row defines the
  column set; every later row must have the same string-key set.
- `Enum8`/`Enum16` inserts reject undeclared integers, NULL on
  non-Nullable columns, and unknown string names.
- PHP 8.5 `ReflectionProperty::setAccessible()` deprecation
  guarded by version. `ZEND_ACC_NOT_SERIALIZABLE` guarded for
  PHP < 8.1.

### Security & Hardening

- Strict full-consumption integer and double parsers across the
  Map, narrow-int, Int128/UInt128, geo, DateTime64, and Time64
  insert paths. Non-numeric strings, fractional doubles, non-finite
  floats, and out-of-range values throw instead of silently
  coercing to 0/0.0 inside the column.
- Single-token placeholder validator: `{name}` placeholders accept
  exactly one identifier (column or table name) and reject
  comma-separated lists. Comma-list callers must use array form.
- Hex literal sanity: `0x...` strings reject embedded NUL bytes
  and partial parses against unsigned integer columns.
- Same-client reentry guard: a userland progress/profile callback
  that fires another query on the same handle throws cleanly
  instead of crashing the worker on the next `ReceiveData`.
- Recursive type-conversion depth cap (32) keeps deeply nested
  structures (`Array(Array(...))`, `Map(K, Tuple(...))`) from
  blowing the stack.
- Public-API consistency: `setSettings()` validates keys,
  `setVerbose(null)` disables verbose mode cleanly, and
  `setProgressCallback(null)` clears the registered callback.

## [0.8.0] - 2026-04-30

Architecture refactor that moves per-Client state from file-scope
`std::map` banks onto the `zend_object` itself. The change unblocks
ZTS support (no more global state to thread-isolate), plugs a
pre-existing leak on bailout (`free_obj` fires; the old userspace-only
`__destruct` did not), and fixes a refcount bug on the progress
callback. ZTS Linux builds are now fully supported; a Windows
`config.w32` ships and is exercised in CI as a build-only smoke
test. Adds streaming via `ClickHouseRowIterator` plus a true
per-row callback path, four new Client knobs / introspection
methods, seven DDL helpers, transparent `LowCardinality(Nullable(T))`
and geo-type round-trips, and `query_id` echo through
`getStatistics()`.

### Added

- Streaming row iterator: `selectStream(string $sql, ...)` returns a
  `ClickHouseRowIterator` (`Iterator` + `Countable`) so large result
  sets walk lazily without materializing as a single PHP array. The
  iterator survives `unset($client)` since blocks own their column
  data via `shared_ptr`.
- True per-row callback path: `selectStreamCallback(string $sql,
  callable $cb, ...)` invokes the callback once per row as blocks
  arrive, never accumulating the full result. Use this for unbounded
  streams.
- Client knobs and introspection: `ping_before_query` constructor
  config key (round-trip ping before each query), `resetConnection()`
  method, `getServerInfo()` (name, version_major/minor/patch,
  revision, timezone, display_name), `getCurrentEndpoint()`
  (host/port of the active endpoint when an endpoints[] pool is in
  use), `setProfileCallback(?callable $cb)` for `Profile` packets
  (rows, blocks, bytes, rows_before_limit, applied_limit).
- `query_id` echoed through `getStatistics()` so callers can correlate
  a recorded statistics snapshot to a server-side query in
  `system.query_log`.
- DDL helpers: `isExists(string $database, string $table): bool`,
  `showDatabases(): array`, `showProcesslist(): array`,
  `getServerVersion(): string`, `tableSize(string $table): array`,
  `truncateTable(string $table): bool`,
  `dropPartition(string $table, string $partition): bool`. All
  identifier arguments validated; `dropPartition` SQL-escapes the
  partition value.
- Type coverage: `LowCardinality(Nullable(String))` and
  `LowCardinality(Nullable(FixedString))` round-trip on both read
  and write paths. Geo types Point, Ring, Polygon, MultiPolygon
  round-trip via `ColumnGeo` (Point as `[Float64, Float64]`, others
  as nested arrays). `SimpleAggregateFunction(f, T)` reads
  transparently as `T`.
- Map matrix expansion. The insert path now accepts any
  `Map(K, V)` over scalar K and V (String, all signed/unsigned
  integer widths, Float32/64, UUID) plus `LowCardinality(String)`
  keys and values. Read path mirrors the same matrix except for
  `LowCardinality` keys (vendor gap). Previously only five
  hardcoded combinations worked.
- `ClickHouseRowIterator` class registered alongside `ClickHouse`.
- smi2/phpClickHouse-style ergonomics:
  - `setSettings()` returns `$this` instead of `bool` so callers
    can chain. Truthy semantics preserved.
  - `setSetting(string $key, mixed $value): static` for single-key
    chainable sugar on top of the array form.
  - `setDatabase(string $database): static` issues `USE` on the
    server and updates the cached default used by helpers like
    `databaseSize()` and `showTables()`. Validates the identifier.
  - `ClickHouseException::getServerCode()`, `getServerName()`,
    `getQueryId()` getter aliases for the existing public
    `server_code`/`server_name`/`query_id` properties. Same data,
    smi2-compatible call shape.
- `selectStatement(string $sql, ...): ClickHouseStatement`
  result-wrapper variant of `select()`. The new
  `ClickHouseStatement` class implements Iterator, Countable,
  ArrayAccess, and JsonSerializable over the materialized rows,
  plus `fetchOne()` / `fetchKeyPair()` / `fetchColumn()` /
  `toArray()` / `statistics()`. Carries a per-call stats snapshot
  so it survives the client running other queries afterwards.
  Read-only: `offsetSet`/`offsetUnset` throw. Plain `select()` is
  unchanged and remains the faster path when you just need the
  array.
- `setVerbose(bool|callable $sink): static` for protocol-level
  lifecycle tracing. Pass `true` to log JSON lines on STDERR,
  `false` to disable, or a callable invoked with
  `($eventName, $context)` per event. Events: `select_start`,
  `data_block`, `select_finish`, `execute_start`,
  `execute_finish`, `server_exception`. Existing
  progress/profile callbacks are unaffected. No-op when off,
  so the hot path stays cheap on production deployments.

### Changed

- Per-Client state (Client*, insert Block, ClientStats, settings,
  progress/profile callbacks, log_enabled, query_log) lives on the
  `zend_object` itself via custom `create_object`/`free_obj`
  handlers. Replaces the seven file-scope `std::map<int, ...>` banks
  keyed on `Z_OBJ_HANDLE`.
- ZTS gate at MINIT removed. The extension loads under `--enable-zts`
  builds; per-object state means no thread-shared mutable state to
  protect.
- `config.w32` rewritten from a 9-line warning stub to a full Windows
  build script that mirrors `config.m4`'s source list, includes, and
  flags. Optional `--enable-clickhouse-openssl` plumbing is mirrored
  via `CHECK_LIB("libssl.lib", ...)`. CI exercises Windows as a build
  + extension-load smoke (no live server tests on Windows).
- CI matrix gains a `linux-zts` job (PHP 8.4 ZTS built from source)
  and a `windows` job (build-only).

### Security & Hardening

- Security and correctness fixes across the input boundary,
  Map / Int128 / hex parsers, recursion paths, and locale-sensitive
  serialization. Wrong-type input now surfaces as `TypeError` instead
  of corrupting memory; adversarial server schemas can no longer
  stack-overflow the worker; narrow-int and 128-bit columns reject
  out-of-range values up front; embedded NUL bytes no longer slip past
  parsers; and Float / typed-parameter formatting is locale-independent.

### Fixed

- IPv4 / IPv6 read paths no longer crash. Vendored clickhouse-cpp
  v2.6.1 made `ColumnIPv4`/`ColumnIPv6` siblings of (not subclasses
  of) `ColumnUInt32`/`ColumnFixedString`, so the prior
  `As<ColumnUInt32>()` / `As<ColumnFixedString>()` calls returned
  null and segfaulted on dereference. Use `ColumnIPv*::AsString(row)`
  for canonical dotted-quad / `::1` form.
- Progress callback zval refcount: `setProgressCallback` now uses
  `ZVAL_COPY` instead of a struct copy, so the callable doesn't get
  freed out from under us when the caller goes out of scope.
- Connection / insert-block leaks on bailout: cleanup runs in the new
  `free_obj` handler, which fires unconditionally. Previously the
  userspace `__destruct` didn't run on fatal errors, leaking the
  underlying `Client*` and any half-open insert stream.
- `selectStreamCallback` row-callback exceptions abort the stream and
  surface immediately instead of sitting buffered in `EG(exception)`
  while the stream consumes remaining rows and `recordQuerySuccess`
  runs. Mirrors the progress / profile / verbose callback pattern.
- Boolean config keys (`compression`, `tcp_nodelay`, `tcp_keepalive`,
  `ssl`, etc.) read the coerced value correctly. The prior path read
  the lval slot after `convert_to_boolean` flipped the type tag,
  picking up stale union storage (a freed string pointer for
  `IS_STRING` input, dval bits for `IS_DOUBLE`); `compression => "true"`
  silently became compression mode 0.
- Negative seconds-based timeouts and TCP-keepalive counters reject
  up front instead of wrapping to giant unsigned through
  `SetSendRetries` / `SetTcpKeepAlive*`.
- `setSettings()` rejects integer keys and empty-string keys
  consistently with `setSetting()`. The bulk form used to silently
  drop integer entries and store unusable empty keys.
- `setVerbose(null)` accepts null as a synonym for `false`, matching
  the other `?callable` setters.
- Streaming-callback OnData, `fetchKeyPair`, and `ClickHouseStatement`
  iterator paths plug zend_string refcount and HashTable leaks on
  `convertToZval` throw and on object-key coercion.

### Changed

- `composer.json` declares `ext-json`; `config.m4` and `config.w32`
  declare `PHP_ADD_EXTENSION_DEP(clickhouse, json)`. Loading against
  a json-less PHP fails at install / dlopen with a clear message
  instead of `undefined symbol: php_json_serializable_ce`.
- `composer.json` `require.php` floor bumped to `>=7.4`. PHP 7.1–7.3
  were never CI-tested; the prior floor was aspirational.
- Linux glibc `x86_64` + `arm64` and macOS `x86_64` + `arm64` pre-built
  binaries now ship via `php/pie-ext-binary-builder` on tag push
  (`release-linux.yml`). NTS only, PHP 8.4 + 8.5. Windows binaries
  continue via `release-windows.yml`.
- CI gains gating ASAN (PHP 8.4), PIE install smoke (PHP 8.4 base
  build, no TLS), `composer.json` validation, and parallel Windows
  builds across `nts`/`ts` × `x86`/`x64`.

### Known limitations

- `SELECT ... WITH TOTALS` and `SETTINGS extremes=1` still throw
  `unimplemented 7` from the cpp layer. clickhouse-cpp v2.6.1 does
  not dispatch the Totals/Extremes packet types
  ([upstream issue #297](https://github.com/ClickHouse/clickhouse-cpp/issues/297));
  `getTotals()` / `getExtremes()` are deferred to a future release.
- `Map(LowCardinality(K), V)` read paths are not yet decoded by
  the vendored library (writes succeed). `showProcesslist()`
  selects a fixed projection of standard columns to avoid the
  unsupported map columns (`ProfileEvents`, `Settings`, `used_*`).

## [0.7.0] - 2026-04-26

Feature release closing the ergonomics gap with smi2/phpClickHouse.
Adds per-query and client-wide settings, server-side typed parameters,
a progress callback, a statistics getter, structured exception fields,
millisecond timeout precision, an associative-row insert helper, and a
small set of SQL helper methods. All additive; no BC breaks.

Method signatures, return types, and class properties are now declared
via a stub-driven arginfo workflow and visible to Reflection / IDEs /
static analyzers.

### Added

- `setSettings(array $settings)` for client-wide ClickHouse settings
  (e.g. `max_execution_time`, `max_memory_usage`, `async_insert`).
  Per-call settings take a 5th array argument on `select()`,
  `insert()`, `execute()`, `writeStart()`. Per-call overrides global.
- Server-side typed parameters via the `{name:Type}` placeholder
  syntax. Routed through `Query::SetParam` so the server quotes and
  parses according to the declared `Type`. Plain `{name}`
  placeholders keep their existing client-side identifier-substitution
  behavior. Arrays format as ClickHouse array literals so
  `Array(UInt32)`, `Array(String)`, etc. round-trip cleanly.
- `setProgressCallback(?callable $cb)` invokes the callable for every
  `Progress` packet during a query, receiving an associative array of
  `rows`, `bytes`, `total_rows`, `written_rows`, `written_bytes`.
- `getStatistics()` returns `rows_read`, `bytes_read`, `total_rows`,
  `written_rows`, `written_bytes`, `blocks`, `rows_before_limit`,
  `applied_limit`, `elapsed_ms` from the last completed query. Reset
  at the start of each `select` / `execute` / `insert` / `writeStart`.
- Structured `ClickHouseException` fields: `server_code` (server
  error code, e.g. 159 for TIMEOUT_EXCEEDED), `server_name` (e.g.
  `DB::Exception`), and `query_id`. Populated on server errors and on
  any throw that has a query-id context; unset on pure client errors.
- `insertAssoc(string $table, array $rows, string $query_id = "",
  array $settings = [])` derives the column list from the keys of
  the first row and forwards to `insert()`.
- SQL helper methods: `databaseSize(?string $database)`,
  `tablesSize(?string $database)`, `partitions(string $table)`,
  `showTables(?string $database, ?string $like)`,
  `showCreateTable(string $table)`, `getServerUptime()`. Each
  validates identifiers against the existing safe-character set.
- Config keys `connect_timeout_ms`, `receive_timeout_ms`, and
  `send_timeout_ms` for sub-second timeout precision. Override the
  existing seconds-based keys when present.
- `enableLogQueries(bool $enabled = true)` toggles a per-client query
  log accumulator; `getLogQueries()` returns the entries and clears
  the buffer. Each entry carries `sql`, `query_id`, `elapsed_ms`,
  `rows_read`, `bytes_read`, `error_code`, `error_message`. Errors
  are recorded with the ClickHouse server code (or `-1` for
  client/network failures).

### Changed

- `select()`, `insert()`, `execute()`, and `writeStart()` now build a
  full `clickhouse::Query` object internally so settings, server-side
  params, progress, and profile callbacks can attach. Behavior of
  existing call sites is unchanged.
- Vendored `clickhouse-cpp` patched to expose
  `Client::BeginInsert(const Query&)` so the streaming insert path
  honors per-query settings and progress callbacks. Documented in
  `lib/clickhouse-cpp/LOCAL_PATCHES.md`.
- Migrated to stub-driven arginfo (`clickhouse.stub.php` + generated
  `clickhouse_arginfo.h`). Method parameter and return types are now
  declared and visible to Reflection / IDEs / static analyzers;
  previously they were untyped at the engine boundary. Behavior is
  unchanged for correctly-typed callers; wrong-type callers now hit
  ZPP at the boundary instead of a custom thrown exception inside the
  method body.
- ClickHouse and ClickHouseException properties are now declared with
  types via the stub.
- Compat shims in `php7_wrapper.h` keep the generated arginfo header
  compiling unchanged across the entire build matrix (PHP 7.4 through
  8.5). On pre-8.0 builds the polyfills drop type information rather
  than emulate it, so reflection signatures revert to untyped on those
  versions; runtime behavior is unchanged.

### For contributors

- New phpt tests `034`–`041` cover structured exception fields,
  settings precedence, typed-param round-trip, progress callback
  firing, fast connect-timeout, `insertAssoc`, each SQL helper, and
  the query log accumulator.

## [0.6.0] - 2026-04-25

Hardening release on top of 0.5.0. Closes a SQL-injection class
through the `{placeholder}` substitution, fixes a handful of
lifecycle crashes around `__construct` failure and orphan
`writeStart`, and resolves several smaller correctness bugs in the
data path. Two upstream clickhouse-cpp v2.6.1 bugs are patched
locally and queued for upstream.

### Security

- `select()` and `execute()` placeholder substitution validates each
  value against an identifier-and-numerics character set; quotes,
  semicolons, backslashes, and other SQL meta-characters are
  rejected before the SQL is built. Closes an injection class that
  was reachable any time a caller fed user input through `$params`.
- `insert()` and `writeStart()` validate table and column
  identifiers against ClickHouse identifier syntax. Empty names,
  leading digits, and shell-meta characters throw before the INSERT
  is built.
- New `ssl_min_protocol_version` config knob (default `tls1.2`) so
  a server speaking only deprecated TLS versions fails closed
  without explicit config.
- `ClickHouseException` messages strip the SQL fragment that
  clickhouse-cpp appends to its errors, so a literal placed in a
  placeholder can't leak back to userland through `e.what()`.
- The `passwd` config key is consumed into `ClientOptions` and
  discarded; it's no longer stored as a PHP-object property, so
  `var_dump`, `serialize`, and reflection don't expose it.
- ZTS PHP builds refuse to load with an `E_CORE_ERROR`. Process-
  global Client state would race on shared handle space.

### Added

- 9 new phpt tests (025-033) covering `ping()`, BC aliases, TLS
  round-trip, `writeStart` query_id propagation, default-database
  config, error paths, placeholder rejection, identifier
  rejection, and object-lifecycle paths.

### Fixed

- `__construct` no longer `RETURN_TRUE`s on connection failure; the
  half-constructed object never reaches userland.
- Every `clientMap.at(key)` site routed through a `getClient()`
  helper that throws `ClickHouseException` on miss. `ping()`
  previously did the lookup outside its `try` block, so
  `std::out_of_range` escaped the PHP boundary unhandled.
- `__destruct` silently no-ops when no client was registered, and
  calls `EndInsert()` if a `writeStart()` was left dangling so the
  server doesn't see a half-open insert.
- `write()` and `writeEnd()` reject calls without a matching
  `writeStart()`. `writeEnd()` erases the in-progress flag only
  after `EndInsert()` returns.
- `Date` insert: dropped the `tm_gmtoff` shift so raw epoch ints
  round-trip TZ-independently.
- `Nullable(Enum8)` / `Nullable(Enum16)`: NULL rows no longer crash
  inside `ColumnEnum::Append`.
- `Decimal` reads apply column scale before formatting. A value
  inserted as `12345.6789012345` now reads back as
  `12345.6789012345`, not the unscaled storage integer.
- `Int128` / `UInt128` string parse rejects malformed input and
  detects overflow during accumulation.
- `to_time_t()` uses `timegm()` instead of `mktime()` so Date and
  DateTime string round-trips don't drift by the runner's TZ.
- `FETCH_ONE` select returns the first row of the result, not the
  first row of the last block.
- `Tuple` insert iterates by tuple arity and validates per-row
  arity, fixing an out-of-bounds read when row count differed
  from arity.
- Signed integer reads (Int8..Int64) cast through `zend_long`;
  negative values no longer surface as huge unsigned numbers.
- `tcp_keepalive_cnt`, `max_compression_chunk_size`, and endpoint
  port bounds-check before truncating.
- Unknown `compression` strings throw instead of silently
  disabling compression.
- HashTable leaks in `insert()` / `write()` error paths.
- Six tests previously TODO-skipped now run.

### Changed

- LICENSE replaced with the canonical PHP-3.01 text (the file
  previously held Apache 2.0, contradicting every source-file
  header, `composer.json`, and the README's license section).
- README documents `Tuple` insert as supported (was listed as
  read-only).
- README benchmark section dropped the unmaintained
  `lizhichao/one-ck` comparison column.

### For contributors

- Vendored `clickhouse-cpp` v2.6.1 patched for two upstream bugs:
  `Client::Impl::BeginInsert` was dropping `query_id` from the wire
  packet, and `ColumnStringBlock::AppendUnsafe` called `memcpy`
  with a NULL source on empty `string_view`. Both documented in
  `lib/clickhouse-cpp/LOCAL_PATCHES.md`. The empty-string fix has
  an upstream PR at clickhouse-cpp#489.
- `CONTRIBUTING.md` spells out the LOCAL_PATCHES.md re-apply step
  on lib bumps.
- ASan CI job is gating, not informational. Switched to
  `-shared-libasan` so `__cxa_throw` interception works across the
  PHP / extension dlopen boundary.
- Compile warnings cleared on PHP 7.4-8.5
  (`-Wunused-but-set-variable`, `-Wswitch`,
  `-Wmaybe-uninitialized`).
- typesToPhp.cpp: integer arms in `insertColumn` and
  `convertToZval`, the five `Map(K, V)` insert permutations, and
  the `DateTime` / `Date` / `Date32` read paths collapsed into
  templated helpers.
- Dead-code sweep: `FAST_ZPP` dead arms (never defined), unused
  macros in `php7_wrapper.h`, TSRM scaffolding in
  `php_clickhouse.h`, commented-out `clickhouse_version`, unused
  `<iostream>` includes, 18 unreachable `break;` after `return;`.
  Roughly 750 lines net removed.
- Migrated remaining `SC_HASHTABLE_FOREACH_START2` call sites to
  `ZEND_HASH_FOREACH_*` directly. The old macro silently dropped
  integer keys.
- Renamed `clientInsertBlack` to `clientInsertBlock` (Block typo).

## [0.5.0] - 2026-04-25

This release renames the extension from `SeasClick` to `php_clickhouse`,
upgrades the vendored client library to ClickHouse/clickhouse-cpp v2.6.1,
and adds significant new functionality. The original SeasClick project
(SeasX/SeasClick on GitHub) appears unmaintained; its last accepted
external PR is from 2020. php_clickhouse is a soft fork that goes its
own way.

### Added

- New PHP class names: `ClickHouse` and `ClickHouseException`. The old
  `SeasClick` and `SeasClickException` names are kept as class aliases
  for this release cycle and removed in 1.0.
- New column types backed by clickhouse-cpp v2.6.1:
  - `Date32`
  - `Time` and `Time64(N)` (requires ClickHouse 25.x or later on the
    server)
  - `DateTime64(N[, timezone])`
  - `Int128`, `UInt128`, `Decimal128(P, S)`, which round-trip as
    decimal strings since PHP integers are 64-bit
  - `LowCardinality(String)` and `LowCardinality(FixedString(N))`
  - `Map(K, V)` for `(String, String)`, `(String, Int64)`,
    `(String, UInt64)`, `(String, Float64)`, and `(Int64, String)`
- New connection / client options on the `__construct` config array:
  - `compression` now accepts `"lz4"`, `"zstd"`, `"none"` in addition
    to `true` / `false`. ZSTD is roughly 1.5-2x denser than LZ4 on
    typical row payloads.
  - `tcp_nodelay`, `tcp_keepalive`, `tcp_keepalive_idle`,
    `tcp_keepalive_intvl`, `tcp_keepalive_cnt`
  - `send_timeout` (companion to `receive_timeout` and
    `connect_timeout`)
  - `endpoints`: list of `[{host, port}, ...]` for round-robin
    failover. The lib walks the list in order on connect failure.
  - `max_compression_chunk_size`
- `query_id` accepted as a final optional argument on `select()`,
  `insert()`, `writeStart()`, and `execute()`. The id propagates to
  ClickHouse's `system.query_log` and is useful for `KILL QUERY` and
  trace correlation.
- TLS support: build with `--enable-clickhouse-openssl`. New config
  keys: `ssl`, `ssl_skip_verify`, `ssl_ca_files` (string or array),
  `ssl_ca_directory`, `ssl_use_default_ca`. Building without the flag
  and passing `ssl: true` raises `ClickHouseException` rather than
  silently downgrading to plaintext.
- Test suite: phpt coverage for Date32, Int128/UInt128/Decimal128,
  LowCardinality, Map (all five K/V combinations), DateTime64,
  Time/Time64, query_id propagation, ZSTD compression, multi-endpoint
  failover. Driven by `tests/_clickhouse.inc` which reads
  `CLICKHOUSE_HOST` / `CLICKHOUSE_PORT` / `CLICKHOUSE_USER` /
  `CLICKHOUSE_PASSWD` from the environment and skips cleanly when no
  server is reachable.
- README documents installation via [PIE](https://github.com/php/pie),
  a Docker recipe for a local ClickHouse server, the full configuration
  surface, and a benchmark table comparing against
  [smi2/phpClickHouse](https://github.com/smi2/phpClickHouse).

### Changed

- Vendored ClickHouse client library bumped from artpaul-fork v1.x to
  the official ClickHouse/clickhouse-cpp v2.6.1.
- Build now requires C++17 (clickhouse-cpp v2 hard requirement).
- Optional dependencies are vendored under `lib/clickhouse-cpp/contrib/`:
  cityhash, lz4, abseil int128, zstd. No external `pkg-config` lookups.
- Insert API rewired from the v1.x `InsertQuery` / `InsertData` /
  `InsertDataEnd` triplet to v2.x `BeginInsert` / `SendInsertBlock` /
  `EndInsert`. PHP-side `writeStart()` / `write()` / `writeEnd()`
  signatures unchanged.
- `ClientOptions` field renames carried through to the PHP-side
  config: `socket_receive_timeout` / `socket_connect_timeout` are now
  `connection_recv_timeout` / `connection_connect_timeout` internally.
  The old PHP-level keys `receive_timeout` / `connect_timeout` are
  preserved.
- PHP version floor: 7.1+ (drops 5.x and 7.0). PHP 7.1, 7.2, 7.4, 8.3,
  8.4, 8.5 all build and pass tests.
- Benchmarks moved from `tests/bench_mark/` to top-level `bench/`.
- Tests `006`-`008` now read connection settings from the environment
  via the shared `_clickhouse.inc` helper, drop their tables at the
  top, and (`008`) order results deterministically. The old
  `host=clickhouse` literal is still the default if no env is set.

### Fixed

- `Decimal` / `Decimal32` / `Decimal64` column reads previously
  downcast to `ColumnFloat32` / `ColumnFloat64` and SEGV'd on any
  pure `SELECT toDecimal128(42, 5)`. All four `Decimal*` variants now
  go through `ColumnDecimal` and round-trip as scaled-integer strings.
- `ZEND_ACC_DTOR` had no equivalent in PHP 8 (the bit value got
  reassigned to `ZEND_ACC_VARIADIC`); the old fallback was crashing
  `zend_register_functions` on extension load on every PHP 8.x build.
- `<cstdint>` now explicitly included in vendored `types.h` and
  `numeric.h`. Older GCC pulled it in transitively from `<atomic>` /
  `<vector>`; GCC 15 stopped doing that and refused to compile
  `uint8_t` / `int16_t` / `uint64_t` references. Backports the same
  fix as upstream's [PR #18](https://github.com/SeasX/SeasClick/pull/18).
- Two arg-info / zend_parse_parameters mismatches that PHP 8.3
  flagged as fatal: `select()` declared 3 required args while ZPP
  accepted 1, and `execute()` declared 2 while ZPP accepted 1. Both
  now declare 1 required argument.

### Removed

- PHP 5 support: branches, `TSRMLS_*` macros, `MAKE_STD_ZVAL`-style
  scaffolding deleted. Net -155 lines from the wrapper layer.
- `package.xml`: PECL is closed; PIE pulls metadata from `composer.json`.
- `EXPERIMENTAL`: PECL stability marker, empty file.
- `travis/`: Travis CI is no longer used. CI lives on GitHub Actions.
- `config.w32.without` Windows stub: replaced with a `config.w32` that
  emits a clear "unsupported" warning. Full Windows build of the
  vendored zstd + absl + lz4 + cityhash is a separate project.

[Unreleased]: https://github.com/iliaal/php_clickhouse/compare/0.15.3...HEAD
[0.15.3]: https://github.com/iliaal/php_clickhouse/releases/tag/0.15.3
[0.15.2]: https://github.com/iliaal/php_clickhouse/releases/tag/0.15.2
[0.15.1]: https://github.com/iliaal/php_clickhouse/releases/tag/0.15.1
[0.15.0]: https://github.com/iliaal/php_clickhouse/releases/tag/0.15.0
[0.14.0]: https://github.com/iliaal/php_clickhouse/releases/tag/0.14.0
[0.13.2]: https://github.com/iliaal/php_clickhouse/releases/tag/0.13.2
[0.13.1]: https://github.com/iliaal/php_clickhouse/releases/tag/0.13.1
[0.13.0]: https://github.com/iliaal/php_clickhouse/releases/tag/0.13.0
[0.12.1]: https://github.com/iliaal/php_clickhouse/releases/tag/0.12.1
[0.12.0]: https://github.com/iliaal/php_clickhouse/releases/tag/0.12.0
[0.11.0]: https://github.com/iliaal/php_clickhouse/releases/tag/0.11.0
[0.10.0]: https://github.com/iliaal/php_clickhouse/releases/tag/0.10.0
[0.9.0]: https://github.com/iliaal/php_clickhouse/releases/tag/0.9.0
[0.8.8]: https://github.com/iliaal/php_clickhouse/releases/tag/0.8.8
[0.8.7]: https://github.com/iliaal/php_clickhouse/releases/tag/0.8.7
[0.8.6]: https://github.com/iliaal/php_clickhouse/releases/tag/0.8.6
[0.8.5]: https://github.com/iliaal/php_clickhouse/releases/tag/0.8.5
[0.8.1]: https://github.com/iliaal/php_clickhouse/releases/tag/0.8.1
[0.8.0]: https://github.com/iliaal/php_clickhouse/releases/tag/0.8.0
[0.7.0]: https://github.com/iliaal/php_clickhouse/releases/tag/0.7.0
[0.6.0]: https://github.com/iliaal/php_clickhouse/releases/tag/0.6.0
[0.5.0]: https://github.com/iliaal/php_clickhouse/releases/tag/0.5.0
