# LogFlow Analyzer

A high-performance log analysis tool that reconstructs the **linear execution flow** of a request across multiple threads, services, and log files — even across 20 GB+ of data on a standard workstation.

Instead of `grep`-ing through mountains of interleaved log lines, you type a Case ID, UUID, username, or any keyword and get back a clean, chronological timeline of exactly what happened, including async threads that were spawned as part of that request.

---

## Why it exists

Production log directories grow fast. A typical 3-day window can produce 20–30 GB of interleaved log lines from dozens of concurrent threads. Finding what actually happened for a single request means:

- Knowing which thread handled it
- Knowing which downstream calls it triggered
- Knowing which async workers picked up the work after the HTTP response was returned

Standard tools (`grep`, `cat`, ELK) either scan everything linearly (slow), require infrastructure setup, or lose thread context entirely. LogFlow Analyzer solves all three problems.

---

## How it works

```
Log files (.log / .txt)
        │
        ▼
  ┌─────────────┐        ┌─────────────────────────────────────────────────────┐
  │  LogIndexer │──────▶ │  RocksDB  (ID → filename:byteOffset, ...)           │
  │  (parallel) │        │  Key: UUID / numeric ID / application number        │
  └─────────────┘        │  Value: comma-separated "file:offset" list          │
                         └─────────────────────────────────────────────────────┘
                                          │
                                          ▼  (on user query)
                         ┌─────────────────────────────────────────────────────┐
                         │  TraceReconstructor                                  │
                         │  1. Index lookup  → list of (file, offset) hits     │
                         │  2. Primary/secondary thread classification          │
                         │  3. Lifecycle boundary scan (prev/next              │
                         │     ResponseLogging from same thread)                │
                         │  4. Async thread detection via UUID expansion        │
                         │  5. PriorityQueue merge → chronological timeline    │
                         └─────────────────────────────────────────────────────┘
                                          │
                                          ▼
                              Reconstructed linear flow
```

### Indexing
`LogIndexer` walks every `.log` / `.txt` file in parallel using **JDK 21 Virtual Threads**. For each line it extracts:

| Pattern | Example |
|---|---|
| Standard UUID | `0f5b6986-83b8-44e4-ba92-0e2869a6dcd2` |
| Numeric ID (6–15 digits) | `2000049`, `881234567890` |
| Application number | `008202662C4000001305` |

Each extracted ID is stored in **RocksDB** as `id → "file:byteOffset"` using a merge operator so concurrent writes are safe without locking. Multi-line response bodies (Spring `ResponseLogging` blocks) are handled specially — body lines are indexed against the parent timestamp's offset so the reconstructor always reads correct thread context.

Noise filters prevent false positives:
- Unix epoch timestamps (`1780966718`)
- 8-digit calendar dates (`20230901`)
- HTTP `Before request [` duplicate lines
- Structural response headers (`===== Response =====`, `Headers:`, `Body:`)

### Searching
`TraceReconstructor` performs a five-step process on every query:

1. **Index lookup** — O(1) RocksDB point-read returns all `file:offset` locations.
2. **Primary vs secondary classification** — a thread is *primary* if the ID appears as the subject of the log line. If it only appears embedded in a bulk data dump (many commas before it = it's one row in a table), the thread is *secondary* and skipped.
3. **Lifecycle boundary scan** — for each primary thread, scans backward up to 2 MB to find the previous `ResponseLogging` from that thread (= start of the HTTP request unit), then forward to find the next one (= end of the unit). This gives per-request scope, not the entire thread history.
4. **Async thread detection** — collects UUIDs from the primary lifecycle, checks each against the index, and pulls in any thread that shares a UUID and falls within a ±30s window. This captures async workers, message queue consumers, and scheduled tasks spawned by the original request.
5. **Timeline merge** — events from all files and threads are merged via a `PriorityQueue<LogEvent>` (sorted by timestamp), deduplicated, and printed as a single readable table.

---

## Tech stack

| Component | Technology | Reason |
|---|---|---|
| Index store | **RocksDB 8.1.1** | LSM-tree, handles millions of keys, merge operator for concurrent writes |
| Concurrency | **JDK 21 Virtual Threads** | Thousands of file-indexing tasks with zero OS thread overhead |
| File I/O | **Memory-mapped files** (`MappedByteBuffer`) | Zero-copy reads, OS page cache, no heap pressure |
| Data model | **Java Records** | Immutable, compact `LogEvent` value objects |
| Sort / merge | **`PriorityQueue`** | O(n log k) merge of k sorted file slices |
| Build | **Maven 3 + Shade plugin** | Fat JAR with all dependencies |
| Runtime | **Java 21 (Eclipse Temurin)** | Virtual threads, records, pattern matching |
| Packaging | **Docker multi-stage build** | No local JDK required |

---

## Quick start

The only prerequisite is **Docker Desktop**. No Java or Maven installation needed.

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

### 3. Build and run

```bash
docker-compose up --build
```

The first run indexes all `.log` and `.txt` files in your directory. Progress is printed every 5 seconds:

```
Indexing 12 files (22.4 GB)...
  [3/12 files | 5.6/22.4 GB | 25%]
  ...
Index ready.
```

Subsequent runs skip indexing automatically (the index is persisted in `./log_index_data`).

### 4. Search

```
================================================
  LogFlow Analyzer ready.
  Enter a Case ID, UUID, keyword, or username.
  Type 'exit' to quit.
================================================

> 2000049
```

---

## Usage examples

### Search by Case / Application ID

```
> 2000049

  [Index] 14 direct hit(s) for "2000049"
  [Threads] 2 directly handling, 1 in bulk data only
  [Skipped] Thread(s) that mention the ID only inside reports/lists:
    ✗ exec-thread-44 in los.log
  [Lifecycle] exec-thread-12 in los.log → 18 event(s)
  [Async] exec-thread-99 in los.log
    → 11 event(s)

╔══════════════════════════════════════════════════════════════════════╗
║  RECONSTRUCTED LINEAR FLOW  │  query: 2000049                       ║
╚══════════════════════════════════════════════════════════════════════╝
Timestamp               │ Level │ Thread       │ Logger                       │ Message
──────────────────────────────────────────────────────────────────────────────────────────
2026-06-09 09:10:28,100 │ INFO  │ exec-thrd-12 │ CaseController               │ Request to get LoanApplicationCase : 2000049
2026-06-09 09:10:28,210 │ DEBUG │ exec-thrd-12 │ CaseRepository               │ SELECT * FROM cases WHERE case_no = 2000049
2026-06-09 09:10:28,340 │ INFO  │ exec-thrd-12 │ ResponseLogging              │ GET /api/case/2000049 200 OK
                         ── exec-thrd-99 ──
2026-06-09 09:10:28,350 │ INFO  │ exec-thrd-99 │ NotificationService          │ Sending notification for case 2000049
```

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

Falls back to a linear scan across all files. Once matching lines are found, any IDs on those lines are used to expand the search via the index.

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
| Indexing speed | ~1.5–2 GB/min |
| Index size (vs raw logs) | ~3–5% |
| Query latency (indexed ID) | < 1 second |
| Query latency (linear scan) | ~30–60 s per 20 GB |
| Memory footprint (indexing) | ~4–6 GB heap |
| Memory footprint (querying) | ~1–2 GB heap |

---

## Configuration

All limits are constants in the source and can be adjusted before building:

| Constant | Location | Default | Purpose |
|---|---|---|---|
| `PRIMARY_SEARCH_CAP` | `TraceReconstructor` | `500` | Max index hits for the user's direct query |
| `MAX_LOCATIONS_PER_ID` | `TraceReconstructor` | `200` | Max hits for chain-expanded IDs (noise guard) |
| `MAX_TIMELINE_EVENTS` | `TraceReconstructor` | `2000` | Max events in the output timeline |
| `LIFECYCLE_MAX` | `TraceReconstructor` | `80` | Events before a lifecycle is treated as a batch job |
| `BACKWARD_SCAN_BYTES` | `TraceReconstructor` | `2 MB` | How far back to scan for the prev `ResponseLogging` |
| `MAX_ASYNC_UUID_CHECK` | `TraceReconstructor` | `20` | UUIDs probed for async thread detection |
| `BATCH_FLUSH_THRESHOLD` | `LogIndexer` | `100,000` | In-memory map size before flushing to RocksDB |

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
│   ├── LogEvent.java            # Immutable record: timestamp, thread, level, logger, message
│   ├── LogIndexer.java          # Parallel indexer → RocksDB
│   ├── TraceReconstructor.java  # Query engine: lookup → lifecycle → async → timeline
│   └── LogFlowAnalyzer.java     # Main entry point, CLI arg parsing, REPL loop
├── Dockerfile                   # Multi-stage build (Maven → JRE)
├── docker-compose.yml           # Volume mounts and run config
├── pom.xml                      # Maven dependencies and shade plugin
└── log_index_data/              # Runtime RocksDB index (gitignored)
```

---

## Troubleshooting

**No results for an ID I know exists**
- The index may be stale. Run with `--reindex` after adding new log files.
- The ID may be shorter than 6 digits (below the numeric ID threshold). Use the linear scan by entering it as a keyword.

**`OutOfMemoryError` during indexing**
- Increase the heap in `Dockerfile`: `-Xmx16g`
- Reduce `BATCH_FLUSH_THRESHOLD` in `LogIndexer.java` to flush to RocksDB more frequently.

**Container exits immediately**
- Ensure `stdin_open: true` and `tty: true` are set in `docker-compose.yml` (they are by default).
- Check that the volume path on the left side of the mount exists on your machine.

**File >2 GB warning**
- RocksDB itself handles large files fine, but `MappedByteBuffer` is limited to 2 GB per file (JVM `int` address space). Files above this size are skipped with a warning. Split large log files before indexing if needed.

---

## License

MIT
