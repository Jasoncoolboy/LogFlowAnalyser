# LogFlow Analyzer

A high-performance log analysis tool that reconstructs the **linear execution flow** of a request across multiple threads, services, and log files — even across 20 GB+ of data on a standard workstation.

Instead of `grep`-ing through mountains of interleaved log lines, you type a Case ID, UUID, username, or any keyword and get back a clean, chronological timeline of exactly what happened, including async threads that were spawned as part of that request.

---

## How it works

```
Log files (.log / .txt)
        │
        ▼
  ┌─────────────┐        ┌─────────────────────────────────────────────────────┐
  │  LogIndexer │──────▶ │  RocksDB — namespaced key → filename:byteOffset      │
  │  (parallel, │        │   V<sep>value           bare-value lookup           │
  │  incremental)│       │   T<sep>type<sep>value  typed lookup (caseNo, ...)   │
  └─────────────┘        │   TH<sep>thread         full cross-file thread hist.│
                         │   TOK<sep>token         free-text token postings    │
                         │   MF<sep>file, SV       incremental manifest/schema │
                         └─────────────────────────────────────────────────────┘
                                          │
                                          ▼  (on user query)
                         ┌─────────────────────────────────────────────────────┐
                         │  TraceReconstructor                                  │
                         │  1. Index/token lookup → list of (file, offset) hits│
                         │  2. Primary/secondary thread classification          │
                         │  3. Hybrid lifecycle boundaries (ResponseLogging     │
                         │     marker scan, falling back to time-gap session   │
                         │     splitting when no marker is found)              │
                         │  4. Related ID expansion (typed IDs → more threads)  │
                         │  5. PriorityQueue merge → chronological timeline    │
                         │  6. Async-bridge causal trace (BFS over shared IDs) │
                         └─────────────────────────────────────────────────────┘
                                          │
                                          ▼
                    Reconstructed linear flow + causal thread-to-thread trace
```

### Indexing
`LogIndexer` walks every `.log` / `.txt` file in parallel using **JDK 21 Virtual Threads**, and by default only (re)indexes files that are new or have grown since the last run (see [Incremental indexing](#incremental-indexing)). For each line it extracts:

| Pattern | Example |
|---|---|
| Standard UUID | `0f5b6986-83b8-44e4-ba92-0e2869a6dcd2` |
| Numeric ID (6–15 digits) | `2000049`, `881234567890` |
| Application number | `008202662C4000001305` |
| Named/typed IDs (configurable) | `caseNo`, `processId`, `cifNo`, `idNumber`, ... — see [`id-patterns.json`](#named-typed-id-config) |

Each extracted ID is stored in **RocksDB**, keyed by a short namespace prefix (bare value, typed `(type, value)`, thread name, or free-text token — see diagram above) using a merge operator so concurrent writes are safe without locking. Multi-line response bodies (Spring `ResponseLogging` blocks) are handled specially — body lines are indexed against the parent timestamp's offset so the reconstructor always reads correct thread context.

Noise filters prevent false positives:
- Unix epoch timestamps (`1780966718`)
- 8-digit calendar dates (`20230901`)
- HTTP `Before request [` duplicate lines
- Structural response headers (`===== Response =====`, `Headers:`, `Body:`)

### Searching
`TraceReconstructor` performs a six-step process on every query:

1. **Index lookup** — O(1) RocksDB point-read returns all `file:offset` locations. If the term isn't a known ID, it's tokenized and looked up in the free-text token index (AND-intersected across tokens) before falling back to a full linear scan.
2. **Primary vs secondary classification** — a thread is *primary* if the ID appears as the subject of the log line. If it only appears embedded in a JSON array bulk response (`[{...`), the thread is *secondary* and skipped.
3. **Hybrid lifecycle boundaries** — for each primary thread, scans backward/forward (up to 2 MB each direction) for the previous/next `ResponseLogging` from that thread. If a file's scan hits its cap without finding one (long-running threads, thread-pool reuse), it falls back to fetching that thread's *entire* cross-file history and splitting it into sessions by a 60-second time gap, instead of silently truncating.
4. **Related ID expansion** — collects named/typed IDs (not just UUIDs/application numbers) from primary lifecycle events, checks each against the typed index, and pulls in any additional threads that reference those IDs but never mention the original search term.
5. **Timeline merge** — events from all files and threads are merged via a `PriorityQueue<LogEvent>` (sorted by timestamp), deduplicated, and printed as a single readable table.
6. **Async-bridge causal trace** — re-scans the gathered timeline for IDs shared by ≥2 thread sessions ("bridges"), then does a BFS from the seed thread(s) to print an explicit `Thread A —(via caseNo=...)→ Thread B` chain, both in the console and as a panel in the HTML report. This directly answers "which thread spawned which, and via what ID" instead of only showing a flat, time-sorted list.

---

## Requirements

- **Docker Desktop** (no Java or Maven installation needed)
- **~2 GB free disk** per 20 GB of logs (for the RocksDB index)

---

## Quick start

### 1. Clone the repository

```bash
git clone https://github.com/Jasoncoolboy/LogFlowAnalyser.git
cd LogFlowAnalyser
```

### 2. Point it at your logs

Open `docker-compose.yml` and update the volume mount to your log directory:

```yaml
volumes:
  - /absolute/path/to/your/logs:/logs   # ← change this
  - ./log_index_data:/db
```

On Windows, use the full path with backslashes:

```yaml
volumes:
  - C:\Users\YourName\logs:/logs
  - ./log_index_data:/db
```

### 3. Build and run

```bash
docker-compose up --build
```

The first run indexes all `.log` and `.txt` files in your directory and then presents an interactive prompt:

```
Indexing 40 files (3.5 GB)...
  [Done] los-log.2026-05-13_0800.0.log   lines=55,535  noise=17,568
  ...
Index ready.

================================================
  LogFlow Analyzer ready.
  Enter a Case ID, UUID, keyword, or username.
  Type 'exit' to quit.
================================================

>
```

Subsequent runs default to **incremental indexing**: unchanged files are skipped, new files are indexed, and files that grew since the last run (the common case for actively-written logs) are indexed only from where the previous run left off — not from scratch. The index is persisted in `./log_index_data`.

---

## Incremental indexing

Every run after the first compares each file's size and modified-time against what was recorded last time:

| Status | Meaning | Action |
|---|---|---|
| `unchanged` | Same size and mtime as last run | Skipped entirely |
| `new` | Not seen before | Indexed from byte 0 |
| `grown` | Size increased since last run | Indexed only from the previous size onward (delta) |
| `changed (anomalous)` | Shrank, or same size but different mtime | **Not** auto-corrected — a warning is printed recommending `--reindex` |
| `deleted` | Present last run, missing now | Its manifest entry is removed; any stale postings are ignored safely at query time |

```
> (no query yet — this happens automatically on startup)
Existing index found — checking for new/changed files...
Plan: new=2, grown=1, unchanged=37, deleted=0, anomalous=0
Indexing 3 file(s) (0.2 GB)...
  [Done] los-log.2026-05-13_1400.0.log  lines=48,210  noise=9,102  (delta from offset 104,857,600)
```

Force a full rebuild any time (required once after changing `id-patterns.json` so new patterns apply everywhere, or if a file is ever flagged `anomalous`):

```bash
docker-compose run --rm log-analyzer /logs --reindex
```

---

## Usage

### Search by Case ID

```
> 0056266

  [Index] 472 direct hit(s) for "0056266"
  [Threads] 33 directly handling, 8 in bulk data only
  [Lifecycle] Defathread-35434 in los-log.2026-05-13_1000.0.log ? 13 event(s)
  [Lifecycle] Defathread-35434 in los-log.2026-05-13_1000.1.log ? 8 event(s)
  ...
  [Expand] 30 related ID(s) found: 1f4d6452 99b8b119 15362068 ...
  [Related] Defathread-35383 via 15362068... in 1 file(s)
  [Related] 40 related thread(s) added via ID expansion

+--------------------------------------------------------------------+
| RECONSTRUCTED LINEAR FLOW | query: 0056266                       |
+--------------------------------------------------------------------+
Timestamp               | Level | Thread       | Logger                       | Message
------------------------------------------------------------------------------------------------------------------------------------------------------
2026-05-13 08:09:17,480 | INFO  | Defathread-.. | WorklistResource            | REST Request to get Assigned Case by Username...
                                  -- Defathread-35437 --
2026-05-13 10:12:27,769 | DEBUG | Defathread-.. | LoanApplicationCaseInstance  | Update Instance
...
------------------------------------------------------------------------------------------------------------------------------------------------------
Total: 1993 event(s)

+--------------------------------------------------------------------+
| CAUSAL TRACE - how each thread connects to the next                 |
+--------------------------------------------------------------------+
  * Defathread-35434  [SEED]  (13 event(s), ...)

  ->  ASYNC BRIDGE  via  caseNo=0056266
      From : Defathread-35434
      To   : Defathread-35383
  * Defathread-35383  (4 event(s), ...)
------------------------------------------------------------------------------------------------------------------------------------------------------
```

The **Causal Trace** section is additive to the flat timeline above it — it explicitly shows which thread pulled in which other thread, and via which shared ID, instead of leaving you to infer it from timestamps alone. It only appears when at least one such bridge exists; the same information is also rendered as a linked panel at the top of the HTML report.

### Narrow by time

Append `--from <datetime> --until <datetime>` (either or both) to any query:

```
> 0056266 --from 2026-05-13 09:00 --until 2026-05-13 11:00
```

Accepted formats: `YYYY-MM-DD`, `YYYY-MM-DD HH:mm`, `YYYY-MM-DD HH:mm:ss`, `YYYY-MM-DD HH:mm:ss,SSS`. Useful for narrowing a very common ID down to a known incident window.

### Search by UUID

```
> 0f5b6986-83b8-44e4-ba92-0e2869a6dcd2
  [Index] 7 direct hit(s) for "0f5b6986-..."
```

Jumps directly to the exact byte offsets — reads only the bytes needed, regardless of file size.

### Search by keyword / free text

```
> Payment Gateway Timeout
```

Resolved via the free-text token index (each word is looked up and AND-intersected, rarest term first) — fast even on 20 GB+, no full file scan needed in the common case. Only if every token is too short or too common to search alone does it fall back to a linear scan across all files. Once matching lines are found, any IDs on those lines are used to expand the search via the index.

### Named/typed ID config

`id-patterns.json` (bundled default at `src/main/resources/id-patterns.json`, seeded with this application's known ID types — `caseNo`, `processId`, `cifNo`, `idNumber`, `financingCreditReportId`, ...) controls which named IDs get extracted, in addition to the generic UUID/numeric/application-number patterns (which are always active as a superset — nothing is lost by customizing this file). Each entry looks like:

```json
"caseNo": {
  "expand": true,
  "min_digits": 7,
  "max_digits": 7,
  "patterns": ["\"caseNo\"\\s*:\\s*\"(\\d{7})\"", "..."]
}
```

- `expand` — whether this ID type participates in related-ID chain expansion (step 4 above) and the causal trace (step 6).
- `min_digits` / `max_digits` — optional digit-length validation, to disambiguate types that share a numeric shape.
- `enabled: false` — disables a type without deleting it.

To customize without rebuilding the image, drop your own `id-patterns.json` next to the persistent index volume (`./log_index_data/id-patterns.json`, i.e. `/db/id-patterns.json` in the container), or pass `--id-config <path>`. After changing it, run with `--reindex` so the new patterns apply to already-indexed files.

### HTML Report

Each search generates an HTML report (`logflow-report-{query}.html`) with:
- **Dark theme** with color-coded log levels
- Events grouped by thread
- **Expandable messages** — click `[+]` on long messages to see the full text
- **Clickable file links** — opens the log file at the exact byte offset

Reports are saved to the `/db` directory (`./log_index_data/` on the host), so they persist after the container stops.

### Pointing file links to your host machine

When running in Docker, the HTML report's file links use container-internal paths (`/logs/file.log`). To make them clickable from your Windows browser, add `--host-path` with the real path on your machine:

```bash
docker-compose run --rm log-analyzer /logs --host-path "C:\Users\YourName\Downloads\prodLogFiles"
```

Or set it in `docker-compose.yml`:
```yaml
command: ["/logs", "--host-path", "C:\\Users\\YourName\\Downloads\\prodLogFiles"]
```

### Force re-index (after adding new log files)

```bash
docker-compose run --rm log-analyzer /logs --reindex
```

Or edit `docker-compose.yml`:
```yaml
command: ["/logs", "--reindex"]
```

---

## Expected log format

LogFlow Analyzer parses this standard Java/Spring log format:

```
2026-06-09 09:10:30,430  INFO  [Default Executor-thread-127]  MyService: Message here
```

| Field | Format |
|---|---|
| Timestamp | `yyyy-MM-dd HH:mm:ss,SSS` (first 23 chars) |
| Level | `INFO`, `DEBUG`, `WARN`, `ERROR` |
| Thread | Inside `[` `]` brackets |
| Logger | Text before `: ` after the thread |
| Message | Everything after `: ` |

Multi-line response bodies (Spring `ResponseLogging`) are supported. http_request logs with `REQUEST DATA:` lines are condensed to `METHOD /path [username]`.

---

## Performance

Tested on a developer workstation (16 GB RAM, SSD):

| Metric | Result |
|---|---|
| Indexing speed (full rebuild) | ~2–3 GB/min |
| Indexing speed (incremental, typical day-to-day) | proportional to new/changed data only, not total corpus size |
| Index size (vs raw logs) | ~6–10% (up from ~3–5% — the thread-history and token indexes add recall/robustness at this cost) |
| Query latency (indexed ID or free-text token match) | < 1 second |
| Query latency (linear scan fallback) | ~30–60 s per 20 GB — now rare; only when every free-text token is too short/common to search alone |
| Memory footprint (indexing) | ~4–6 GB heap |
| Memory footprint (querying) | ~1–2 GB heap |

---

## Configuration

All limits are constants in the source and can be adjusted before building:

| Constant | Location (TraceReconstructor.java) | Default | Purpose |
|---|---|---|---|
| `PRIMARY_SEARCH_CAP` | `TraceReconstructor.java` | `500` | Max index hits for the user's direct query |
| `MAX_LOCATIONS_PER_ID` | `TraceReconstructor.java` | `200` | Max hits for chain-expanded IDs (noise guard) |
| `MAX_TIMELINE_EVENTS` | `TraceReconstructor.java` | `2000` | Max events in the output timeline |
| `LIFECYCLE_MAX` | `TraceReconstructor.java` | `80` | Events before a lifecycle is treated as a batch job |
| `BACKWARD_SCAN_BYTES` | `TraceReconstructor.java` | `2 MB` | How far back to scan for the prev `ResponseLogging` |
| `FORWARD_SCAN_BYTES` | `TraceReconstructor.java` | `2 MB` | How far forward to scan for the next `ResponseLogging` before falling back to session-splitting |
| `SESSION_GAP_SECONDS` | `ThreadLifecycle.java` | `60` | Time gap that splits a thread's raw history into separate sessions (hybrid-lifecycle fallback) |
| `BATCH_FLUSH_THRESHOLD` | `LogIndexer.java` | `100,000` | In-memory map size before flushing to RocksDB |

CLI flags: `--reindex` (force full rebuild), `--host-path <path>` (make HTML report file-links open on your host machine), `--id-config <path>` (override the named ID-type config).

JVM heap is configured in `Dockerfile`:
```dockerfile
ENTRYPOINT ["java", "-Xms4g", "-Xmx8g", "-jar", "app.jar"]
```

Increase `-Xmx` for very large directories (>30 GB).

---

## Project structure

```
LogFlowAnalyser/
├── src/main/java/com/logflow/analyzer/
│   ├── LogEvent.java              # Immutable record: timestamp, thread, level, logger, message, reason, sessionId
│   ├── LogIndexer.java            # Parallel + incremental indexer → namespaced RocksDB keys
│   ├── TraceReconstructor.java    # Query engine: lookup → lifecycle → ID expansion → timeline → causal trace
│   ├── LogFlowAnalyzer.java       # Main entry point, CLI arg parsing, REPL loop
│   ├── IdPatternConfig.java       # Loads/compiles id-patterns.json
│   ├── IdExtractor.java           # Named/typed ID extraction engine (index + expansion, shared)
│   ├── ExtractedId.java           # (idType, idValue, expandable) record
│   ├── SourceFileManifest.java    # Per-file (size, mtime) tracking for incremental indexing
│   ├── ThreadLifecycle.java       # Time-gap session splitting (hybrid-lifecycle fallback)
│   ├── BridgeTraceBuilder.java    # BFS over shared IDs across sessions → causal trace
│   └── Tokenizer.java             # Shared index-time/query-time tokenizer (free-text search)
├── src/main/resources/
│   └── id-patterns.json           # Bundled default named ID-type config
├── src/test/java/com/logflow/analyzer/   # JUnit 5 unit tests
├── Dockerfile                     # Multi-stage build (Maven → JRE)
├── docker-compose.yml             # Volume mounts and run config
├── pom.xml                        # Maven dependencies and shade plugin
└── log_index_data/                # Runtime RocksDB index (gitignored)
```

---

## Troubleshooting

**No results for an ID I know exists**
- The index may be missing recent files. Incremental indexing runs automatically on startup, but if you suspect it skipped something, run with `--reindex`.
- The ID may be shorter than 6 digits (below the numeric ID threshold) and not covered by any named type in `id-patterns.json`. Entering it as a keyword still works if it appears as a standalone token (≥3 chars) in the message text — otherwise it falls back to a linear scan.

**`OutOfMemoryError` during indexing**
- Increase the heap in `Dockerfile`: `-Xmx16g`
- Reduce `BATCH_FLUSH_THRESHOLD` in `LogIndexer.java` to flush to RocksDB more frequently.

**Container exits immediately**
- Ensure `stdin_open: true` and `tty: true` are set in `docker-compose.yml` (they are by default).
- Check that the volume path on the left side of the mount exists on your machine.

**"Existing index used an older format. Performing a one-time full reindex..."**
- This is expected exactly once when upgrading from a version of this tool that predates the namespaced RocksDB key scheme (or any future incompatible schema change). It's a one-time, automatic, safe migration — not an error — and only ever triggers a full rebuild, never a silent misread of old data.

**A file is reported as "changed unexpectedly (shrank...)" during incremental indexing**
- Incremental indexing only knows how to safely handle files that grow (the normal case for actively-written logs) or are added/removed. A file that shrank or was rewritten in place isn't auto-corrected — run with `--reindex` to rebuild cleanly.

---

## License

MIT
