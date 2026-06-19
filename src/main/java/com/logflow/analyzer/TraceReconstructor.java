package com.logflow.analyzer;

import java.io.*;
import java.nio.*;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.*;
import java.util.regex.*;

public class TraceReconstructor {
    private final LogIndexer indexer;
    private final String logDir;

    private static final DateTimeFormatter FORMATTER =
        DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss,SSS");

    // Full ID pattern (numeric + UUID)
    private static final Pattern ID_PATTERN = Pattern.compile(
        "([a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12})" +
        "|(\\b\\d{6,15}\\b)",
        Pattern.CASE_INSENSITIVE
    );
    // UUID-only pattern used for async detection (more specific than numeric IDs)
    private static final Pattern UUID_PATTERN = Pattern.compile(
        "[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}",
        Pattern.CASE_INSENSITIVE
    );

    // ─── LIMITS ──────────────────────────────────────────────────────────────
    private static final int MAX_LOCATIONS_PER_ID = 200;
    private static final int MAX_TIMELINE_EVENTS     = 2_000;
    // Primary search cap: higher than expansion cap because the user explicitly
    // asked for this ID. We never return null for the user's own query.
    // Chain/async expansion still uses MAX_LOCATIONS_PER_ID = 200.
    private static final int PRIMARY_SEARCH_CAP      = 500;
    private static final int MAX_ASYNC_UUID_CHECK = 20;   // UUIDs to probe for async threads
    // If a thread lifecycle has more than this many events it is likely a long-running
    // batch/scheduled job with no ResponseLogging end marker. We cap and filter.
    private static final int LIFECYCLE_MAX        = 80;
    private static final int BACKWARD_SCAN_BYTES  = 2 * 1024 * 1024; // 2MB backward for prev ResponseLogging

    private static final Pattern HTTP_CONDENSE = Pattern.compile(
        "REQUEST DATA: ((GET|POST|PUT|DELETE|PATCH|HEAD) [^,]+).*?\"username\":\"([^\"]+)\""
    );

    // File cache — each log file is memory-mapped once per search
    private final Map<String, MappedByteBuffer> fileCache = new HashMap<>();

    public TraceReconstructor(LogIndexer indexer, String logDir) {
        this.indexer = indexer;
        this.logDir  = logDir;
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  MAIN ENTRY POINT
    // ─────────────────────────────────────────────────────────────────────────
    public void searchAndPrint(String input) throws Exception {
        fileCache.clear();
        PriorityQueue<LogEvent> timeline = new PriorityQueue<>();
        System.out.println("Searching...");

        // ── Step 1: index lookup ──────────────────────────────────────────────
        String locations = indexer.getLocationsCapped(input.trim(), PRIMARY_SEARCH_CAP);
        if (locations == null) {
            // Truly not in the index — either the ID doesn't appear in any
            // indexed log file, or the index is stale (run with --reindex).
            System.out.println("  [Scan] \"" + input.trim() + "\" not found in index.");
            System.out.println("         Possible reasons:");
            System.out.println("           1. This ID does not appear in the indexed log files.");
            System.out.println("           2. The index is stale — restart with --reindex if you added new log files.");
            System.out.println("         Falling back to linear scan (slow on large directories)...");
            linearScan(input.trim(), timeline);
            printTimeline(timeline, input);
            return;
        }

        String[] locs = locations.split(",");
        // Warn if we hit the primary cap — the ID has even more entries in the index.
        // The result still shows the first PRIMARY_SEARCH_CAP locations, unlike
        // chain-expansion IDs which return null at the limit.
        if (locs.length >= PRIMARY_SEARCH_CAP) {
            System.out.printf("  [Index] %,d+ direct hit(s) for \"%s\" (capped at %,d — use a more specific ID to narrow down)%n",
                PRIMARY_SEARCH_CAP, input.trim(), PRIMARY_SEARCH_CAP);
        } else {
            System.out.printf("  [Index] %,d direct hit(s) for \"%s\"%n", locs.length, input.trim());
        }

        // ── Step 2: read hit lines, classify threads as PRIMARY or SECONDARY ───
        //
        // PRIMARY  — thread is specifically handling this ID.
        //   "Request to get LoanApplicationCase : 0056363"  ← short, ID is subject
        //
        // SECONDARY — ID only appears inside a bulk data dump (report row, list).
        //   "result [{CASE_NO=0056363, APPLICANT_NAME=..., PAYOUT_METHOD=...}, ...]"
        //   Signature: many commas before the ID = it is one element in a table.
        //
        // Key = "filename::thread"
        Map<String, Long> firstOffsetByKey  = new LinkedHashMap<>();
        Map<String, Long> lastOffsetByKey   = new LinkedHashMap<>();
        Set<String>       primaryKeys       = new LinkedHashSet<>();
        Set<String>       secondaryOnlyKeys = new LinkedHashSet<>();

        for (String loc : locs) {
            int colon = loc.lastIndexOf(':');
            if (colon < 0) continue;
            String file   = loc.substring(0, colon);
            long   offset = Long.parseLong(loc.substring(colon + 1));

            MappedByteBuffer buf = getMappedBuffer(file);
            if (buf == null) continue;
            String line = readLineAt(buf, offset);
            if (line == null) continue;

            LogEvent ev = parseLine(line, file, offset);
            if (ev == null) continue;

            String key = file + "::" + ev.thread();
            firstOffsetByKey.merge(key, offset, Math::min);
            lastOffsetByKey .merge(key, offset, Math::max);

            if (isPrimaryHit(line, input.trim())) {
                primaryKeys.add(key);
                secondaryOnlyKeys.remove(key); // upgrade: this thread also has a primary hit
            } else if (!primaryKeys.contains(key)) {
                secondaryOnlyKeys.add(key);
            }
        }

        System.out.printf("  [Threads] %d directly handling, %d in bulk data only%n",
            primaryKeys.size(), secondaryOnlyKeys.size());

        if (!secondaryOnlyKeys.isEmpty()) {
            System.out.println("  [Skipped] Thread(s) that mention the ID only inside reports/lists:");
            for (String sk : secondaryOnlyKeys) {
                String[] sp = sk.split("::", 2);
                System.out.printf("    ✗ %s in %s%n", shortThread(sp[1]), sp[0]);
            }
        }

        // ── Step 3: lifecycle boundaries + read — PRIMARY threads only ────────
        //
        // START = line after the PREVIOUS ResponseLogging from the same thread
        // END   = the NEXT ResponseLogging from the same thread (inclusive)
        //
        // Large lifecycle guard: scheduled/batch threads have no ResponseLogging
        // end marker so findNextResponseLogging scans to end-of-file, producing
        // hundreds of noisy events. trimLifecycle() caps these at LIFECYCLE_MAX
        // while always preserving lines that directly mention the searched ID.

        Map<String, long[]> lifecycleByKey = new LinkedHashMap<>();

        for (String key : primaryKeys) {
            String[] kp   = key.split("::", 2);
            String file   = kp[0];
            String thread = kp[1];
            long first    = firstOffsetByKey.get(key);
            long last     = lastOffsetByKey.get(key);

            MappedByteBuffer buf = getMappedBuffer(file);
            if (buf == null) continue;

            long startBound, endBound;
            if (file.contains("http_request")) {
                startBound = first;
                endBound   = last;
            } else {
                startBound = findPrevResponseLogging(buf, first, thread);
                endBound   = findNextResponseLogging(buf, last,  thread);
            }

            lifecycleByKey.put(key, new long[]{startBound, endBound});

            List<LogEvent> sliceEvents =
                readThreadLifecycle(buf, file, startBound, endBound, thread);

            // Trim if this looks like a long-running batch/scheduled job
            sliceEvents = trimLifecycle(sliceEvents, input.trim());

            System.out.printf("  [Lifecycle] %s in %s → %d event(s)%n",
                shortThread(thread), file, sliceEvents.size());

            for (LogEvent e : sliceEvents)
                if (timeline.size() < MAX_TIMELINE_EVENTS) timeline.add(e);
        }

        // ── Step 4: async thread detection ───────────────────────────────────
        //
        // A thread is "async from the ongoing process" if:
        //   a) It shares a UUID found in the primary lifecycle's log messages
        //   b) Its events fall within the primary lifecycle's time window (± slack)
        //
        // We only probe UUIDs (not numeric IDs) because they are specific enough
        // to represent a shared transaction/object, not just a coincidental number.
        if (!timeline.isEmpty()) {
            addAsyncThreads(timeline, lifecycleByKey);
        }

        if (timeline.isEmpty()) {
            System.out.println("No results found for: " + input);
            return;
        }
        printTimeline(timeline, input);
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  ASYNC THREAD DETECTION
    // ─────────────────────────────────────────────────────────────────────────
    private void addAsyncThreads(PriorityQueue<LogEvent> timeline,
                                  Map<String, long[]> processedKeys) throws Exception {
        // Snapshot current events (don't iterate while adding)
        List<LogEvent> snapshot = new ArrayList<>(timeline);

        // Determine primary time window
        LocalDateTime wStart = snapshot.stream().map(LogEvent::timestamp)
            .min(LocalDateTime::compareTo).orElse(null);
        LocalDateTime wEnd = snapshot.stream().map(LogEvent::timestamp)
            .max(LocalDateTime::compareTo).orElse(null);
        if (wStart == null) return;

        // Give 30s slack after the primary lifecycle ends for truly async work
        wStart = wStart.minusSeconds(5);
        wEnd   = wEnd.plusSeconds(30);

        // Collect unique UUIDs from all primary lifecycle messages (capped)
        Set<String> uuids = new LinkedHashSet<>();
        for (LogEvent e : snapshot) {
            Matcher m = UUID_PATTERN.matcher(e.message());
            while (m.find() && uuids.size() < MAX_ASYNC_UUID_CHECK) uuids.add(m.group());
        }
        if (uuids.isEmpty()) return;

        List<LogEvent> asyncEventsToAdd = new ArrayList<>();
        int asyncCount = 0;
        final LocalDateTime finalWStart = wStart, finalWEnd = wEnd;

        for (String uuid : uuids) {
            String locs = indexer.getLocations(uuid, MAX_LOCATIONS_PER_ID);
            if (locs == null) continue;

            for (String loc : locs.split(",")) {
                int c = loc.lastIndexOf(':');
                if (c < 0) continue;
                String file   = loc.substring(0, c);
                long   offset = Long.parseLong(loc.substring(c + 1));

                MappedByteBuffer buf = getMappedBuffer(file);
                if (buf == null) continue;
                String line = readLineAt(buf, offset);
                if (line == null) continue;

                LogEvent ev = parseLine(line, file, offset);
                if (ev == null) continue;

                // Skip: already a primary thread
                String lcKey = file + "::" + ev.thread();
                if (processedKeys.containsKey(lcKey)) continue;

                // Skip: outside time window (not truly async from our request)
                if (ev.timestamp().isBefore(finalWStart) || ev.timestamp().isAfter(finalWEnd)) continue;

                // ✓ This thread is async — find its lifecycle and read it
                if (!processedKeys.containsKey(lcKey)) {
                    boolean isHttp = file.contains("http_request");
                    long startBound = isHttp ? offset : findPrevResponseLogging(buf, offset, ev.thread());
                    long endBound   = isHttp ? offset : findNextResponseLogging(buf, offset, ev.thread());

                    processedKeys.put(lcKey, new long[]{startBound, endBound});
                    asyncCount++;
                    System.out.printf("  [Async] %s in %s%n", shortThread(ev.thread()), file);

                    List<LogEvent> asyncSlice =
                        readThreadLifecycle(buf, file, startBound, endBound, ev.thread());
                    asyncEventsToAdd.addAll(asyncSlice);
                    System.out.printf("    → %d event(s)%n", asyncSlice.size());
                }
            }
        }

        for (LogEvent ae : asyncEventsToAdd)
            if (timeline.size() < MAX_TIMELINE_EVENTS) timeline.add(ae);

        if (asyncCount > 0)
            System.out.printf("  [Async] %d async thread(s) added%n", asyncCount);
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  LIFECYCLE BOUNDARY SCANNING
    // ─────────────────────────────────────────────────────────────────────────

    /**
     * Scans UP TO 2MB BACKWARD from fromOffset, looking for the previous
     * ResponseLogging line from the same thread.
     *
     * Returns byte offset of the line IMMEDIATELY AFTER that ResponseLogging
     * (= start of the next request unit), or the start of the scan window
     * if not found.
     */
    private long findPrevResponseLogging(MappedByteBuffer buf, long fromOffset, String thread) {
        String marker   = "[" + thread + "]";
        int    chunkLen = (int) Math.min(fromOffset, BACKWARD_SCAN_BYTES);
        if (chunkLen == 0) return 0;

        long   chunkStart = fromOffset - chunkLen;
        byte[] chunk      = new byte[chunkLen];
        buf.duplicate().position((int) chunkStart).get(chunk);

        // Walk backward through the chunk, finding line boundaries
        int lineEnd = chunkLen; // exclusive end of current line (in chunk coords)
        for (int i = chunkLen - 1; i >= 0; i--) {
            if (chunk[i] == '\n' || i == 0) {
                int lineStart = (chunk[i] == '\n') ? i + 1 : 0;
                if (lineEnd > lineStart) {
                    String line = new String(chunk, lineStart, lineEnd - lineStart,
                        StandardCharsets.UTF_8).replace("\r", "");
                    if (line.contains(marker) && line.contains("ResponseLogging")) {
                        // lineEnd in chunk coords = absolute offset chunkStart + lineEnd
                        // The next line starts at that position + 1 (for the \n at i)
                        return chunkStart + i + 1;
                    }
                }
                lineEnd = i; // the '\n' at i is not part of the next (earlier) line
            }
        }
        // Searched 2MB backward with no hit → treat chunk start as lifecycle start
        return chunkStart;
    }

    /**
     * Scans FORWARD from fromOffset looking for the next ResponseLogging line
     * from the same thread.
     *
     * Returns byte offset of that line (inclusive), or end of buffer if not found.
     */
    private long findNextResponseLogging(MappedByteBuffer buf, long fromOffset, String thread) {
        String           marker = "[" + thread + "]";
        MappedByteBuffer view   = buf.duplicate();
        if (fromOffset >= buf.limit()) return buf.limit();
        view.position((int) fromOffset);

        byte[] tmp     = new byte[8192];
        long   linePos = fromOffset;

        while (view.hasRemaining()) {
            long lStart = linePos;
            int  len    = 0;
            while (view.hasRemaining()) {
                byte b = view.get();
                if (b == '\n') break;
                if (b != '\r' && len < tmp.length) tmp[len++] = b;
            }
            linePos = view.position();
            String line = new String(tmp, 0, len, StandardCharsets.UTF_8);
            if (line.contains(marker) && line.contains("ResponseLogging")) {
                return lStart;
            }
        }
        return buf.limit();
    }

    /**
     * Reads every log line in [startOffset … endOffset] that belongs to the
     * given thread. Other threads' lines (which are interleaved in the same
     * file) are skipped entirely.
     *
     * This is a single sequential pass through a section of the memory-mapped
     * file — no random seeks, no OS calls.
     */
    private List<LogEvent> readThreadLifecycle(MappedByteBuffer buf, String fileName,
                                                long startOffset, long endOffset, String thread) {
        List<LogEvent>   events = new ArrayList<>();
        String           marker = "[" + thread + "]";
        MappedByteBuffer view   = buf.duplicate();
        view.position((int) startOffset);

        byte[] tmp     = new byte[8192];
        long   linePos = startOffset;

        while (view.hasRemaining() && linePos <= endOffset) {
            long lStart = linePos;
            int  len    = 0;
            while (view.hasRemaining()) {
                byte b = view.get();
                if (b == '\n') break;
                if (b != '\r' && len < tmp.length) tmp[len++] = b;
            }
            linePos = view.position();

            // Fast filter: skip lines that don't even contain the thread marker
            // (avoids String construction for the majority of interleaved lines)
            boolean hasMarker = false;
            byte[] markerBytes = marker.getBytes(StandardCharsets.UTF_8);
            outer:
            for (int i = 0; i <= len - markerBytes.length; i++) {
                for (int j = 0; j < markerBytes.length; j++) {
                    if (tmp[i + j] != markerBytes[j]) continue outer;
                }
                hasMarker = true;
                break;
            }
            if (!hasMarker) continue;

            String    line  = new String(tmp, 0, len, StandardCharsets.UTF_8);
            LogEvent  event = parseLine(line, fileName, lStart);
            if (event != null) events.add(event);
        }
        return events;
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  MEMORY-MAPPED FILE CACHE
    // ─────────────────────────────────────────────────────────────────────────
    private MappedByteBuffer getMappedBuffer(String filename) {
        return fileCache.computeIfAbsent(filename, fname -> {
            File f = new File(logDir, fname);
            if (!f.exists() || f.length() == 0) return null;
            if (f.length() > (long) Integer.MAX_VALUE) {
                System.err.println("  [Warn] " + fname + " >2 GB — cannot memory-map.");
                return null;
            }
            try (FileChannel fc = FileChannel.open(f.toPath(), StandardOpenOption.READ)) {
                MappedByteBuffer b = fc.map(FileChannel.MapMode.READ_ONLY, 0, fc.size());
                System.out.printf("    [Map] %s (%.1f MB)%n", fname, f.length() / (1024.0 * 1024));
                return b;
            } catch (IOException e) {
                System.err.println("  [Warn] Cannot map " + fname + ": " + e.getMessage());
                return null;
            }
        });
    }

    private String readLineAt(MappedByteBuffer buf, long offset) {
        if (offset >= buf.limit()) return null;
        MappedByteBuffer view = buf.duplicate();
        view.position((int) offset);
        byte[] tmp = new byte[8192];
        int len = 0;
        while (view.hasRemaining()) {
            byte b = view.get();
            if (b == '\n') break;
            if (b != '\r' && len < tmp.length) tmp[len++] = b;
        }
        return len == 0 ? null : new String(tmp, 0, len, StandardCharsets.UTF_8);
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  DISPLAY
    // ─────────────────────────────────────────────────────────────────────────
    private void printTimeline(PriorityQueue<LogEvent> timeline, String query) {
        System.out.println("\n╔══════════════════════════════════════════════════════════════════════╗");
        System.out.printf ("║  RECONSTRUCTED LINEAR FLOW  │  query: %-30s║%n", truncate(query, 30));
        System.out.println("╚══════════════════════════════════════════════════════════════════════╝");
        System.out.printf("%-23s │ %-5s │ %-12s │ %-28s │ %s%n",
            "Timestamp", "Level", "Thread", "Logger", "Message");
        System.out.println("─".repeat(150));

        // Deduplicate by timestamp + message prefix
        Set<String>    seen   = new HashSet<>();
        List<LogEvent> sorted = new ArrayList<>();
        while (!timeline.isEmpty()) {
            LogEvent e = timeline.poll();
            String   k = e.timestamp() + "|" + e.message().substring(0, Math.min(80, e.message().length()));
            if (seen.add(k)) sorted.add(e);
        }

        // Group by thread: print a divider when the active thread changes
        String prevThread = null;
        for (LogEvent e : sorted) {
            String th = shortThread(e.thread());
            if (!th.equals(prevThread)) {
                if (prevThread != null)
                    System.out.printf("%-23s   %-5s   %-12s%n", "", "", "── " + th + " ──");
                prevThread = th;
            }
            System.out.printf("%-23s │ %-5s │ %-12s │ %-28s │ %s%n",
                e.timestamp().format(FORMATTER),
                truncate(e.level(), 5),
                truncate(th, 12),
                truncate(e.logger(), 28),
                e.message());
        }

        System.out.println("─".repeat(150));
        System.out.printf("Total: %d event(s)%s%n",
            sorted.size(),
            sorted.size() >= MAX_TIMELINE_EVENTS ? "  ← limit reached" : "");
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  PARSING  —  bracket-based thread extraction (fixes the split(" ",5) bug)
    //
    //  Log format:  2026-05-19 21:00:03,286 INFO  [Default Executor-thread-12388] Logger: Msg
    //               |←  23 chars  →|      |←bracket→|
    //
    //  The old split(" ", 5) broke when level was padded (INFO = 4 chars + 2 spaces)
    //  vs DEBUG (5 chars + 1 space), causing thread names to be extracted incorrectly.
    //  Bracket-based parsing is format-independent.
    // ─────────────────────────────────────────────────────────────────────────
    private LogEvent parseLine(String line, String fileName, long offset) {
        try {
            if (line.length() < 25) return null;

            // Timestamp: always the first 23 characters
            LocalDateTime ts = LocalDateTime.parse(line.substring(0, 23),
                DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss,SSS"));

            // Log level: between char 24 and the '[' that opens the thread name
            int bracketOpen = line.indexOf('[', 23);
            if (bracketOpen < 0) return null;
            String level = line.substring(24, bracketOpen).trim();

            // Thread name: between '[' and the matching ']'
            int bracketClose = line.indexOf(']', bracketOpen + 1);
            if (bracketClose < 0) return null;
            String thread = line.substring(bracketOpen + 1, bracketClose);

            // Logger + message: after '] '
            if (bracketClose + 2 >= line.length()) return null;
            String remainder = line.substring(bracketClose + 2);
            int    colonIdx  = remainder.indexOf(": ");
            String logger    = colonIdx >= 0 ? remainder.substring(0, colonIdx)  : "Unknown";
            String message   = colonIdx >= 0 ? remainder.substring(colonIdx + 2) : remainder;

            if ("CommonsRequestLoggingFilter".equals(logger)) {
                message = condenseHttpMessage(message);
            } else if (message.length() > 300) {
                message = message.substring(0, 297) + "…";
            }

            return new LogEvent(ts, thread, level, logger, message, fileName, offset);
        } catch (DateTimeParseException | StringIndexOutOfBoundsException e) {
            return null; // continuation lines, stack traces, response bodies
        }
    }

    private String condenseHttpMessage(String message) {
        Matcher m = HTTP_CONDENSE.matcher(message);
        if (m.find()) {
            String methodPath = m.group(1);
            String username   = m.group(3);
            String payload    = "";
            int pi = message.lastIndexOf("payload=");
            if (pi >= 0) {
                String raw = message.substring(pi + 8).replaceAll("\\s+", "");
                payload = " | payload=" + truncate(raw, 100);
            }
            return methodPath + " [" + username + "]" + payload;
        }
        int ci = message.indexOf(", client=");
        return ci >= 0 ? message.substring(0, ci) : truncate(message, 200);
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  LINEAR SCAN  —  fallback for terms not in the index
    // ─────────────────────────────────────────────────────────────────────────
    private void linearScan(String text, PriorityQueue<LogEvent> timeline) throws IOException {
        try (var stream = Files.walk(Paths.get(logDir))) {
            stream.filter(Files::isRegularFile)
                  .filter(p -> p.toString().endsWith(".log") || p.toString().endsWith(".txt"))
                  .forEach(path -> {
                      try (BufferedReader br = Files.newBufferedReader(path)) {
                          String line; long offset = 0;
                          while ((line = br.readLine()) != null) {
                              if (timeline.size() < MAX_TIMELINE_EVENTS && line.contains(text)) {
                                  LogEvent e = parseLine(line, path.getFileName().toString(), offset);
                                  if (e != null) timeline.add(e);
                              }
                              offset += line.length() + 1;
                          }
                      } catch (IOException e) { e.printStackTrace(); }
                  });
        }
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  UTILITIES
    // ─────────────────────────────────────────────────────────────────────────

    // ─────────────────────────────────────────────────────────────────────────
    //  PRIMARY HIT DETECTION
    //  Determines whether a log line is specifically about the searched ID
    //  (primary) or merely contains it as one element in a bulk data dump
    //  (secondary).
    //
    //  Method: count the commas that appear BEFORE the ID position in the line.
    //  A high comma count (> BULK_COMMA_THRESHOLD) means the ID is embedded in a
    //  list or table row — the thread is processing many records, not this one.
    //
    //  Examples:
    //    PRIMARY  "Request to get LoanApplicationCase : 0056363"         commas=0
    //    PRIMARY  "Complete Task [PF004] | [0056363] |[1273618]"         commas=0
    //    SECONDARY "result [{CREATED_DATE=..., CASE_NO=0056363, ...}]"   commas=12
    // ─────────────────────────────────────────────────────────────────────────
    private static final int BULK_COMMA_THRESHOLD = 8;

    private boolean isPrimaryHit(String line, String searchedId) {
        if (line == null) return false;
        int idPos = line.indexOf(searchedId);
        if (idPos < 0) return false;

        // Short lines are almost always primary — no room for a bulk data dump
        if (line.length() <= 400) return true;

        // Count commas before the ID; many commas = ID inside a table row / list
        int commas = 0;
        for (int i = 0; i < idPos; i++) {
            if (line.charAt(i) == ',') {
                commas++;
                if (commas > BULK_COMMA_THRESHOLD) return false;
            }
        }
        return true;
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  LIFECYCLE TRIM
    //  For threads whose lifecycle scan returned many events (batch jobs,
    //  report generators) — likely because no ResponseLogging end boundary was
    //  found — we trim aggressively:
    //    • Keep the first few events (lifecycle start context)
    //    • Keep every event that directly mentions the searched ID
    //    • Keep the last few events (lifecycle end context)
    //  This prevents a 400-event scheduled job from burying the real trace.
    // ─────────────────────────────────────────────────────────────────────────
    private List<LogEvent> trimLifecycle(List<LogEvent> events, String searchedId) {
        if (events.size() <= LIFECYCLE_MAX) return events;

        int head = 5; // events to keep from the start
        int tail = 5; // events to keep from the end

        List<LogEvent> trimmed = new ArrayList<>();

        // Head
        for (int i = 0; i < Math.min(head, events.size()); i++)
            trimmed.add(events.get(i));

        // All lines that directly mention the searched ID (excluding head/tail)
        for (int i = head; i < events.size() - tail; i++) {
            LogEvent e = events.get(i);
            if (e.message().contains(searchedId)) trimmed.add(e);
        }

        // Tail
        int tailStart = Math.max(head, events.size() - tail);
        for (int i = tailStart; i < events.size(); i++)
            trimmed.add(events.get(i));

        // Deduplicate (head/tail might overlap if lifecycle is small)
        List<LogEvent> deduped = new ArrayList<>();
        Set<Long> seen = new LinkedHashSet<>();
        for (LogEvent e : trimmed) {
            if (seen.add(e.offset())) deduped.add(e);
        }

        System.out.printf("    [Trim] %,d events → %,d (batch job; showing start, ID hits, end)%n",
            events.size(), deduped.size());
        return deduped;
    }

    /** "Default Executor-thread-5483" → "thread-5483" */
    private String shortThread(String thread) {
        int idx = thread.lastIndexOf("thread-");
        if (idx >= 0) return thread.substring(idx);
        return thread.length() > 15 ? "…" + thread.substring(thread.length() - 12) : thread;
    }

    private String truncate(String s, int len) {
        if (s == null) return "";
        return s.length() > len ? s.substring(0, len - 1) + "…" : s;
    }
}