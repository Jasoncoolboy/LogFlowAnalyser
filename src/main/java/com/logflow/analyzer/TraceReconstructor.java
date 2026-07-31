package com.logflow.analyzer;

import java.io.*;
import java.nio.*;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.*;
import java.util.regex.*;

public class TraceReconstructor {
    private final LogIndexer indexer;
    private final String logDir;
    private final String hostLogDir;
    private final IdExtractor idExtractor;

    private static final DateTimeFormatter FORMATTER =
        DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss,SSS");

    // ─── LIMITS ──────────────────────────────────────────────────────────────
    private static final int MAX_LOCATIONS_PER_ID = 200;
    private static final int MAX_TIMELINE_EVENTS     = 2_000;
    // Primary search cap: higher than expansion cap because the user explicitly
    // asked for this ID. We never return null for the user's own query.
    // Chain/async expansion still uses MAX_LOCATIONS_PER_ID = 200.
    private static final int PRIMARY_SEARCH_CAP      = 500;
    // If a thread lifecycle has more than this many events it is likely a long-running
    // batch/scheduled job with no ResponseLogging end marker. We cap and filter.
    private static final int LIFECYCLE_MAX        = 80;
    private static final int BACKWARD_SCAN_BYTES  = 2 * 1024 * 1024; // 2MB backward for prev ResponseLogging
    private static final int FORWARD_SCAN_BYTES   = 2 * 1024 * 1024; // 2MB forward for next ResponseLogging
    private static final int MAX_EXPANSION_IDS = 30;

    private static final Pattern HTTP_CONDENSE = Pattern.compile(
        "REQUEST DATA: ((GET|POST|PUT|DELETE|PATCH|HEAD) [^,]+).*?\"username\":\"([^\"]+)\""
    );

    // File cache — each log file is memory-mapped once per search
    private final Map<String, MappedByteBuffer> fileCache = new HashMap<>();

    public TraceReconstructor(LogIndexer indexer, String logDir, String hostLogDir, IdExtractor idExtractor) {
        this.indexer = indexer;
        this.logDir  = logDir;
        this.hostLogDir = hostLogDir;
        this.idExtractor = idExtractor;
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  QUERY INPUT — optional "--from"/"--until" time-window suffix
    // ─────────────────────────────────────────────────────────────────────────
    private record QueryInput(String term, LocalDateTime from, LocalDateTime until) {}

    private static final Pattern TIME_FLAGS = Pattern.compile(
        "\\s*--(from|until)\\s+(\\d{4}-\\d{2}-\\d{2}(?:[ T]\\d{2}:\\d{2}(?::\\d{2}(?:[.,]\\d{1,3})?)?)?)",
        Pattern.CASE_INSENSITIVE
    );

    /**
     * Parses "&lt;term&gt; [--from &lt;datetime&gt;] [--until &lt;datetime&gt;]" from a raw REPL
     * line. Accepted datetime shapes: YYYY-MM-DD, YYYY-MM-DD HH:mm, YYYY-MM-DD HH:mm:ss,
     * YYYY-MM-DD HH:mm:ss,SSS (comma or dot for millis, space or 'T' as separator).
     */
    private QueryInput parseQueryInput(String raw) {
        Matcher m = TIME_FLAGS.matcher(raw);
        LocalDateTime from = null, until = null;
        int firstFlagStart = -1;

        while (m.find()) {
            if (firstFlagStart < 0) firstFlagStart = m.start();
            String kind = m.group(1).toLowerCase();
            LocalDateTime parsed = parseFlagDateTime(m.group(2), "until".equals(kind));
            if ("from".equals(kind)) from = parsed;
            else until = parsed;
        }

        String term = (firstFlagStart >= 0) ? raw.substring(0, firstFlagStart).trim() : raw.trim();
        return new QueryInput(term, from, until);
    }

    private static LocalDateTime parseFlagDateTime(String rawValue, boolean endOfDayIfDateOnly) {
        String value = rawValue.trim().replace('T', ' ').replace('.', ',');

        if (value.matches("\\d{4}-\\d{2}-\\d{2}")) {
            java.time.LocalDate date = java.time.LocalDate.parse(value, DateTimeFormatter.ofPattern("yyyy-MM-dd"));
            LocalDateTime dt = date.atStartOfDay();
            return endOfDayIfDateOnly ? dt.plusDays(1).minusNanos(1_000_000) : dt;
        }

        String[] patterns = { "yyyy-MM-dd HH:mm:ss,SSS", "yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd HH:mm" };
        for (String p : patterns) {
            try {
                return LocalDateTime.parse(value, DateTimeFormatter.ofPattern(p));
            } catch (DateTimeParseException ignored) { }
        }
        System.err.println("  [Warn] Could not parse time filter value: \"" + rawValue + "\" - ignoring this bound.");
        return null;
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  MAIN ENTRY POINT
    // ─────────────────────────────────────────────────────────────────────────
    public void searchAndPrint(String input) throws Exception {
        fileCache.clear();
        QueryInput query = parseQueryInput(input);
        String term = query.term();

        PriorityQueue<LogEvent> timeline = new PriorityQueue<>();
        Set<String> seedSessionIds = new LinkedHashSet<>();
        System.out.println("Searching...");
        if (query.from() != null || query.until() != null) {
            System.out.printf("  [Filter] time window: %s .. %s%n",
                query.from() != null ? query.from().format(FORMATTER) : "-infinity",
                query.until() != null ? query.until().format(FORMATTER) : "now");
        }

        // ── Step 1: index lookup ──────────────────────────────────────────────
        String locations = indexer.getLocationsCapped(term, PRIMARY_SEARCH_CAP);

        Map<String, List<Map.Entry<String, Long>>> hitsByThread = new LinkedHashMap<>();
        Set<String> primaryThreads   = new LinkedHashSet<>();
        Set<String> secondaryThreads = new LinkedHashSet<>();

        if (locations == null) {
            // Not a known ID. Try the free-text token index before the slow linear scan.
            System.out.println("  [Scan] \"" + term + "\" not found in ID index.");
            List<LogEvent> keywordHits = keywordSearch(term);

            if (keywordHits.isEmpty()) {
                System.out.println("         Falling back to linear scan (slow on large directories)...");
                linearScan(term, timeline);
                printTimeline(timeline, input);
                return;
            }

            System.out.printf("  [Tokens] %d hit(s) for \"%s\" via free-text index%n", keywordHits.size(), term);
            for (LogEvent ev : keywordHits) {
                if (query.from() != null && ev.timestamp().isBefore(query.from())) continue;
                if (query.until() != null && ev.timestamp().isAfter(query.until())) continue;
                hitsByThread.computeIfAbsent(ev.thread(), k -> new ArrayList<>())
                    .add(new AbstractMap.SimpleEntry<>(ev.fileName(), ev.offset()));
                // A keyword hit's own line IS the match — no bulk-JSON ambiguity to resolve.
                primaryThreads.add(ev.thread());
            }
        } else {
            String[] locs = locations.split(",");
            // Warn if we hit the primary cap — the ID has even more entries in the index.
            if (locs.length >= PRIMARY_SEARCH_CAP) {
                System.out.printf("  [Index] %,d+ direct hit(s) for \"%s\" (capped at %,d - use a more specific ID to narrow down)%n",
                    PRIMARY_SEARCH_CAP, term, PRIMARY_SEARCH_CAP);
            } else {
                System.out.printf("  [Index] %,d direct hit(s) for \"%s\"%n", locs.length, term);
            }

            for (String loc : locs) {
                int colon = loc.lastIndexOf(':');
                if (colon < 0) continue;
                String file = loc.substring(0, colon);
                long offset;
                try { offset = Long.parseLong(loc.substring(colon + 1)); } catch (NumberFormatException nfe) { continue; }

                MappedByteBuffer buf = getMappedBuffer(file);
                if (buf == null) continue;
                String line = readLineAt(buf, offset);
                if (line == null) continue;

                LogEvent ev = parseLine(line, file, offset);
                if (ev == null) continue;
                if (query.from() != null && ev.timestamp().isBefore(query.from())) continue;
                if (query.until() != null && ev.timestamp().isAfter(query.until())) continue;

                String thread = ev.thread();
                hitsByThread.computeIfAbsent(thread, k -> new ArrayList<>())
                    .add(new AbstractMap.SimpleEntry<>(file, offset));

                if (isPrimaryHit(line, term)) {
                    primaryThreads.add(thread);
                    secondaryThreads.remove(thread);
                } else if (!primaryThreads.contains(thread)) {
                    secondaryThreads.add(thread);
                }
            }
        }

        System.out.printf("  [Threads] %d directly handling, %d in bulk data only%n",
            primaryThreads.size(), secondaryThreads.size());

        if (!secondaryThreads.isEmpty()) {
            System.out.println("  [Skipped] Thread(s) that mention the ID only inside reports/lists:");
            for (String t : secondaryThreads) {
                System.out.printf("    x %s in %d file(s)%n", shortThread(t),
                    hitsByThread.get(t).stream().map(Map.Entry::getKey).distinct().count());
            }
        }

        // ── Step 3: lifecycle boundaries + read — PRIMARY threads only ────────
        for (String thread : primaryThreads) {
            List<Map.Entry<String, Long>> threadHits = hitsByThread.get(thread);
            Set<String> hitKeys = new HashSet<>();
            Map<String, List<Long>> byFile = new LinkedHashMap<>();
            for (Map.Entry<String, Long> e : threadHits) {
                byFile.computeIfAbsent(e.getKey(), k -> new ArrayList<>()).add(e.getValue());
                hitKeys.add(e.getKey() + ":" + e.getValue());
            }

            List<LogEvent> events = resolveThreadLifecycle(thread, byFile, term, seedSessionIds);
            for (LogEvent e : events) {
                if (timeline.size() >= MAX_TIMELINE_EVENTS) break;
                if (query.from() != null && e.timestamp().isBefore(query.from())) continue;
                if (query.until() != null && e.timestamp().isAfter(query.until())) continue;
                boolean isDirectHit = hitKeys.contains(e.fileName() + ":" + e.offset());
                timeline.add(e.withReason(isDirectHit ? LogEvent.Reason.SEED : LogEvent.Reason.LIFECYCLE));
            }
        }

        // ── Step 4: related ID extraction + expansion ──────────────────────
        Set<String> processedThreads = new LinkedHashSet<>(primaryThreads);
        if (!timeline.isEmpty()) {
            expandRelatedIds(timeline, processedThreads, query);
        }

        if (timeline.isEmpty()) {
            System.out.println("No results found for: " + input);
            return;
        }

        // Snapshot before printTimeline drains the queue
        List<LogEvent> snapshotForHtml = new ArrayList<>();
        PriorityQueue<LogEvent> copy = new PriorityQueue<>(timeline);
        while (!copy.isEmpty()) snapshotForHtml.add(copy.poll());

        // ── Step 5: async-bridge causal trace (annotation pass over the gathered timeline) ──
        Map<String, List<LogEvent>> bySession = new LinkedHashMap<>();
        for (LogEvent e : snapshotForHtml) {
            String sid = e.sessionId() != null ? e.sessionId() : e.thread();
            bySession.computeIfAbsent(sid, k -> new ArrayList<>()).add(e);
        }
        BridgeTraceBuilder.Result bridges = BridgeTraceBuilder.build(bySession, seedSessionIds, idExtractor);

        printTimeline(timeline, input);
        printBridgeTrace(bridges, bySession);
        saveHtmlReport(snapshotForHtml, input, bridges, bySession);
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  FREE-TEXT KEYWORD SEARCH (token-postings index)
    // ─────────────────────────────────────────────────────────────────────────

    /**
     * Tokenizes the query the same way indexing does, looks up each token, and
     * AND-intersects postings (rarest-term-first) instead of jumping straight
     * to a full linear scan. Returns an empty list if no token yields usable
     * postings (caller then falls back to linearScan).
     */
    private List<LogEvent> keywordSearch(String query) throws Exception {
        List<String> tokens = Tokenizer.tokenize(query);
        if (tokens.isEmpty()) return List.of();

        List<Set<String>> postingsPerToken = new ArrayList<>();
        for (String token : tokens) {
            String locs = indexer.getTokenLocations(token, MAX_LOCATIONS_PER_ID);
            if (locs == null) {
                System.out.printf("  [Tokens] \"%s\" is too common to search alone - skipped%n", token);
                continue;
            }
            postingsPerToken.add(new HashSet<>(Arrays.asList(locs.split(","))));
        }
        if (postingsPerToken.isEmpty()) return List.of();

        postingsPerToken.sort(Comparator.comparingInt(Set::size));
        Set<String> intersection = new LinkedHashSet<>(postingsPerToken.get(0));
        for (int i = 1; i < postingsPerToken.size() && !intersection.isEmpty(); i++) {
            intersection.retainAll(postingsPerToken.get(i));
        }

        List<LogEvent> hits = new ArrayList<>();
        for (String loc : intersection) {
            int c = loc.lastIndexOf(':');
            if (c < 0) continue;
            String file = loc.substring(0, c);
            long offset;
            try { offset = Long.parseLong(loc.substring(c + 1)); } catch (NumberFormatException nfe) { continue; }
            MappedByteBuffer buf = getMappedBuffer(file);
            if (buf == null) continue;
            String line = readLineAt(buf, offset);
            if (line == null) continue;
            LogEvent ev = parseLine(line, file, offset);
            if (ev != null) hits.add(ev);
        }
        return hits;
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  RELATED ID EXPANSION
    //  Finds additional threads related to the search via shared named/typed
    //  IDs (caseNo, financingCreditReportId, processId, UUIDs, ...) that appear
    //  within the primary time window.
    // ─────────────────────────────────────────────────────────────────────────
    private void expandRelatedIds(PriorityQueue<LogEvent> timeline,
                                   Set<String> processedThreads,
                                   QueryInput query) throws Exception {
        List<LogEvent> snapshot = new ArrayList<>(timeline);

        LocalDateTime wStart = snapshot.stream().map(LogEvent::timestamp)
            .min(LocalDateTime::compareTo).orElse(null);
        LocalDateTime wEnd = snapshot.stream().map(LogEvent::timestamp)
            .max(LocalDateTime::compareTo).orElse(null);
        if (wStart == null) return;

        wStart = wStart.minusSeconds(5);
        wEnd   = wEnd.plusSeconds(30);
        if (query.from() != null && query.from().isAfter(wStart)) wStart = query.from();
        if (query.until() != null && query.until().isBefore(wEnd)) wEnd = query.until();
        final LocalDateTime finalWStart = wStart, finalWEnd = wEnd;

        // Collect expandable IDs from primary lifecycle messages using the same
        // named/typed extractor used at index time — broader than the old
        // UUID/application-number-only scan, and collision-safe via typed lookup.
        List<ExtractedId> expandIds = new ArrayList<>();
        Set<String> seenDedup = new HashSet<>();
        outer:
        for (LogEvent e : snapshot) {
            for (ExtractedId id : idExtractor.extract(e.message())) {
                if (!id.expandable()) continue;
                if (seenDedup.add(id.idType() + ' ' + id.idValue())) {
                    expandIds.add(id);
                    if (expandIds.size() >= MAX_EXPANSION_IDS) break outer;
                }
            }
        }
        if (expandIds.isEmpty()) return;

        System.out.printf("  [Expand] %d related ID(s) found: ", expandIds.size());
        int shown = 0;
        for (ExtractedId eid : expandIds) {
            if (shown++ >= 5) { System.out.print(" ..."); break; }
            System.out.print(eid.idType() + "=" + truncate(eid.idValue(), 10) + " ");
        }
        System.out.println();

        int expandedThreadCount = 0;

        for (ExtractedId eid : expandIds) {
            String locs = indexer.getLocationsTyped(eid.idType(), eid.idValue(), MAX_LOCATIONS_PER_ID);
            if (locs == null) continue;

            // Single pass: parse every location once, building thread -> file -> offsets
            // directly (the old code re-parsed/re-split this list once per discovered thread).
            Map<String, Map<String, List<Long>>> byThreadThenFile = new LinkedHashMap<>();
            for (String loc : locs.split(",")) {
                int c = loc.lastIndexOf(':');
                if (c < 0) continue;
                String file = loc.substring(0, c);
                long offset;
                try { offset = Long.parseLong(loc.substring(c + 1)); } catch (NumberFormatException nfe) { continue; }

                MappedByteBuffer buf = getMappedBuffer(file);
                if (buf == null) continue;
                String line = readLineAt(buf, offset);
                if (line == null) continue;
                LogEvent ev = parseLine(line, file, offset);
                if (ev == null) continue;

                String thread = ev.thread();
                if (processedThreads.contains(thread)) continue;
                if (ev.timestamp().isBefore(finalWStart) || ev.timestamp().isAfter(finalWEnd)) continue;

                byThreadThenFile.computeIfAbsent(thread, k -> new LinkedHashMap<>())
                    .computeIfAbsent(file, k -> new ArrayList<>())
                    .add(offset);
            }

            for (Map.Entry<String, Map<String, List<Long>>> te : byThreadThenFile.entrySet()) {
                String thread = te.getKey();
                if (processedThreads.contains(thread)) continue; // may have been added by an earlier eid this loop
                processedThreads.add(thread);
                expandedThreadCount++;

                System.out.printf("  [Related] %s via %s=%s in %d file(s)%n",
                    shortThread(thread), eid.idType(), truncate(eid.idValue(), 12), te.getValue().size());

                Set<String> ignoredSessionIds = new LinkedHashSet<>();
                List<LogEvent> events = resolveThreadLifecycle(thread, te.getValue(), "", ignoredSessionIds);
                int added = 0;
                for (LogEvent e : events) {
                    if (timeline.size() >= MAX_TIMELINE_EVENTS) break;
                    if (e.timestamp().isBefore(finalWStart) || e.timestamp().isAfter(finalWEnd)) continue;
                    timeline.add(e.withReason(LogEvent.Reason.RELATED_EXPANSION));
                    added++;
                }
                System.out.printf("    -> %d event(s)%n", added);
            }
        }

        if (expandedThreadCount > 0)
            System.out.printf("  [Related] %d related thread(s) added via ID expansion%n", expandedThreadCount);
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  THREAD-AWARE HYBRID LIFECYCLE RESOLUTION
    //  Tries the precise marker-based per-file scan first (proven present in
    //  real data); if every file's scan is trustworthy, uses those exact
    //  slices unchanged. If any file's scan hit its cap without finding a
    //  marker, falls back to session-splitting over the thread's full
    //  cross-file history instead of silently truncating.
    // ─────────────────────────────────────────────────────────────────────────
    private List<LogEvent> resolveThreadLifecycle(String thread, Map<String, List<Long>> byFile,
                                                    String searchedId, Set<String> sessionIdsOut) throws Exception {
        Map<String, BoundaryScan> startScans = new LinkedHashMap<>();
        Map<String, BoundaryScan> endScans   = new LinkedHashMap<>();
        boolean allTrustworthy = !byFile.isEmpty();

        for (Map.Entry<String, List<Long>> fe : byFile.entrySet()) {
            String file = fe.getKey();
            List<Long> offsets = fe.getValue();
            long first = Collections.min(offsets);
            long last  = Collections.max(offsets);

            MappedByteBuffer buf = getMappedBuffer(file);
            if (buf == null) { allTrustworthy = false; continue; }

            BoundaryScan startScan, endScan;
            if (file.contains("http_request")) {
                startScan = new BoundaryScan(first, true);
                endScan   = new BoundaryScan(last, true);
            } else {
                startScan = findPrevResponseLogging(buf, first, thread);
                endScan   = findNextResponseLogging(buf, last, thread);
            }
            startScans.put(file, startScan);
            endScans.put(file, endScan);
            if (!startScan.markerFound() || !endScan.markerFound()) allTrustworthy = false;
        }

        List<LogEvent> result = new ArrayList<>();

        if (allTrustworthy) {
            for (Map.Entry<String, List<Long>> fe : byFile.entrySet()) {
                String file = fe.getKey();
                MappedByteBuffer buf = getMappedBuffer(file);
                if (buf == null) continue;
                long startBound = startScans.get(file).offset();
                long endBound   = endScans.get(file).offset();

                List<LogEvent> sliceEvents = readThreadLifecycle(buf, file, startBound, endBound, thread);
                sliceEvents = trimLifecycle(sliceEvents, searchedId);

                String sessionId = thread + "#" + file + "@" + startBound;
                sessionIdsOut.add(sessionId);
                for (LogEvent e : sliceEvents) result.add(e.withSessionId(sessionId));

                System.out.printf("  [Lifecycle] %s in %s -> %d event(s)%n",
                    shortThread(thread), file, sliceEvents.size());
            }
            return result;
        }

        // ── Fallback: full cross-file thread history, split into sessions by time gap ──
        String locs = indexer.getThreadLocations(thread, MAX_LOCATIONS_PER_ID);
        if (locs == null) {
            // Thread history too large/absent to fetch safely — use whichever
            // per-file slices we DO have (even if not fully trustworthy) rather
            // than nothing.
            for (Map.Entry<String, List<Long>> fe : byFile.entrySet()) {
                String file = fe.getKey();
                MappedByteBuffer buf = getMappedBuffer(file);
                if (buf == null) continue;
                long startBound = startScans.getOrDefault(file, new BoundaryScan(0, false)).offset();
                long endBound   = endScans.getOrDefault(file, new BoundaryScan(buf.limit(), false)).offset();
                List<LogEvent> sliceEvents = trimLifecycle(readThreadLifecycle(buf, file, startBound, endBound, thread), searchedId);
                String sessionId = thread + "#" + file + "@" + startBound;
                sessionIdsOut.add(sessionId);
                for (LogEvent e : sliceEvents) result.add(e.withSessionId(sessionId));
            }
            return result;
        }

        List<LogEvent> fullHistory = new ArrayList<>();
        for (String loc : locs.split(",")) {
            int c = loc.lastIndexOf(':');
            if (c < 0) continue;
            String f = loc.substring(0, c);
            long o;
            try { o = Long.parseLong(loc.substring(c + 1)); } catch (NumberFormatException nfe) { continue; }
            MappedByteBuffer buf = getMappedBuffer(f);
            if (buf == null) continue;
            String line = readLineAt(buf, o);
            if (line == null) continue;
            LogEvent ev = parseLine(line, f, o);
            if (ev != null) fullHistory.add(ev);
        }
        fullHistory.sort(Comparator.naturalOrder());

        Set<String> hitKeys = new HashSet<>();
        for (Map.Entry<String, List<Long>> fe : byFile.entrySet()) {
            for (Long o : fe.getValue()) hitKeys.add(fe.getKey() + ":" + o);
        }

        List<List<LogEvent>> sessions = ThreadLifecycle.splitIntoSessions(
            fullHistory, Duration.ofSeconds(ThreadLifecycle.SESSION_GAP_SECONDS));

        for (int i = 0; i < sessions.size(); i++) {
            List<LogEvent> session = sessions.get(i);
            boolean isMatch = false;
            for (LogEvent e : session) {
                if (hitKeys.contains(e.fileName() + ":" + e.offset())) { isMatch = true; break; }
            }
            if (!isMatch) continue;

            String sessionId = thread + "#session" + (i + 1);
            sessionIdsOut.add(sessionId);
            List<LogEvent> trimmed = trimLifecycle(session, searchedId);
            for (LogEvent e : trimmed) result.add(e.withSessionId(sessionId));

            System.out.printf("  [Lifecycle] %s via cross-file session-split -> %d event(s) (session %d/%d)%n",
                shortThread(thread), trimmed.size(), i + 1, sessions.size());
        }
        return result;
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  LIFECYCLE BOUNDARY SCANNING
    // ─────────────────────────────────────────────────────────────────────────

    /**
     * Whether a boundary scan actually found a ResponseLogging marker (or
     * legitimately reached a file edge with nothing further to check), versus
     * merely hit its scan-window cap without finding one. Only the latter is
     * untrustworthy and should trigger the session-split fallback.
     */
    private record BoundaryScan(long offset, boolean markerFound) {}

    /**
     * Scans UP TO BACKWARD_SCAN_BYTES BACKWARD from fromOffset, looking for the
     * previous ResponseLogging line from the same thread.
     */
    private BoundaryScan findPrevResponseLogging(MappedByteBuffer buf, long fromOffset, String thread) {
        String marker   = "[" + thread + "]";
        int    chunkLen = (int) Math.min(fromOffset, BACKWARD_SCAN_BYTES);
        if (chunkLen == 0) return new BoundaryScan(0, true); // nothing before this offset — definitionally the start

        long   chunkStart = fromOffset - chunkLen;
        byte[] chunk      = new byte[chunkLen];
        buf.duplicate().position((int) chunkStart).get(chunk);

        int lineEnd = chunkLen; // exclusive end of current line (in chunk coords)
        for (int i = chunkLen - 1; i >= 0; i--) {
            if (chunk[i] == '\n' || i == 0) {
                int lineStart = (chunk[i] == '\n') ? i + 1 : 0;
                if (lineEnd > lineStart) {
                    String line = new String(chunk, lineStart, lineEnd - lineStart,
                        StandardCharsets.UTF_8).replace("\r", "");
                    if (line.contains(marker) && line.contains("ResponseLogging")) {
                        return new BoundaryScan(chunkStart + i + 1, true);
                    }
                }
                lineEnd = i;
            }
        }
        // Scanned the whole window with no hit. If that window covered the
        // entire file from byte 0, there's nothing further back to miss —
        // trustworthy. Otherwise we hit the cap partway through — untrustworthy.
        boolean reachedFileStart = (chunkStart == 0);
        return new BoundaryScan(chunkStart, reachedFileStart);
    }

    /**
     * Scans FORWARD from fromOffset (bounded by FORWARD_SCAN_BYTES) looking for
     * the next ResponseLogging line from the same thread.
     */
    private BoundaryScan findNextResponseLogging(MappedByteBuffer buf, long fromOffset, String thread) {
        String marker = "[" + thread + "]";
        long   limit   = buf.limit();
        if (fromOffset >= limit) return new BoundaryScan(limit, true); // already at/past EOF — nothing to miss

        long scanLimit = Math.min(limit, fromOffset + FORWARD_SCAN_BYTES);
        MappedByteBuffer view = buf.duplicate();
        view.position((int) fromOffset);

        long linePos = fromOffset;
        ByteArrayOutputStream baos = new ByteArrayOutputStream(8192); // hoisted out of the loop

        while (view.hasRemaining() && linePos < scanLimit) {
            long lStart = linePos;
            baos.reset();
            while (view.hasRemaining()) {
                byte b = view.get();
                if (b == '\n') break;
                if (b != '\r') baos.write(b);
            }
            linePos = view.position();
            String line = new String(baos.toByteArray(), StandardCharsets.UTF_8);
            if (line.contains(marker) && line.contains("ResponseLogging")) {
                return new BoundaryScan(lStart, true);
            }
        }
        if (!view.hasRemaining()) {
            // Reached true EOF without finding a marker — nothing more exists to miss.
            return new BoundaryScan(limit, true);
        }
        // Hit the forward scan cap without finding a marker.
        return new BoundaryScan(scanLimit, false);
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
        byte[]           markerBytes = marker.getBytes(StandardCharsets.UTF_8); // hoisted out of the loop
        MappedByteBuffer view   = buf.duplicate();
        view.position((int) startOffset);

        long linePos = startOffset;
        ByteArrayOutputStream baos = new ByteArrayOutputStream(8192); // hoisted out of the loop

        while (view.hasRemaining() && linePos <= endOffset) {
            long lStart = linePos;
            baos.reset();
            while (view.hasRemaining()) {
                byte b = view.get();
                if (b == '\n') break;
                if (b != '\r') baos.write(b);
            }
            linePos = view.position();
            byte[] tmp = baos.toByteArray();

            // Fast filter: skip lines that don't even contain the thread marker
            // (avoids String construction for the majority of interleaved lines)
            boolean hasMarker = false;
            outer:
            for (int i = 0; i <= tmp.length - markerBytes.length; i++) {
                for (int j = 0; j < markerBytes.length; j++) {
                    if (tmp[i + j] != markerBytes[j]) continue outer;
                }
                hasMarker = true;
                break;
            }
            if (!hasMarker) continue;

            String    line  = new String(tmp, StandardCharsets.UTF_8);
            LogEvent  event = parseLine(line, fileName, lStart);
            if (event != null) events.add(event);
        }
        return events;
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  ASYNC-BRIDGE CAUSAL TRACE — console rendering
    // ─────────────────────────────────────────────────────────────────────────
    private void printBridgeTrace(BridgeTraceBuilder.Result bridges, Map<String, List<LogEvent>> bySession) {
        if (bridges.edges().isEmpty()) return; // nothing beyond the flat timeline to add

        System.out.println();
        System.out.println("+--------------------------------------------------------------------+");
        System.out.println("| CAUSAL TRACE - how each thread connects to the next                 |");
        System.out.println("+--------------------------------------------------------------------+");

        Map<String, BridgeTraceBuilder.Edge> incomingEdge = new HashMap<>();
        for (BridgeTraceBuilder.Edge e : bridges.edges()) incomingEdge.put(e.toSessionId(), e);

        for (String sessionId : bridges.orderedSessionIds()) {
            List<LogEvent> events = bySession.get(sessionId);
            if (events == null || events.isEmpty()) continue;
            String threadName = events.get(0).thread();

            BridgeTraceBuilder.Edge incoming = incomingEdge.get(sessionId);
            if (incoming != null) {
                List<LogEvent> fromEvents = bySession.get(incoming.fromSessionId());
                String fromThread = (fromEvents != null && !fromEvents.isEmpty())
                    ? fromEvents.get(0).thread() : incoming.fromSessionId();
                System.out.printf("%n  ->  ASYNC BRIDGE  via  %s=%s%n", incoming.idType(), incoming.idValue());
                System.out.printf("      From : %s%n", shortThread(fromThread));
                System.out.printf("      To   : %s%n", shortThread(threadName));
            }

            boolean isSeed = bridges.seedSessionIds().contains(sessionId);
            System.out.printf("  * %s%s  (%d event(s), %s .. %s)%n",
                shortThread(threadName),
                isSeed ? "  [SEED]" : "",
                events.size(),
                events.get(0).timestamp().format(FORMATTER),
                events.get(events.size() - 1).timestamp().format(FORMATTER));
        }
        System.out.println("-".repeat(150));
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
        ByteArrayOutputStream baos = new ByteArrayOutputStream(8192);
        while (view.hasRemaining()) {
            byte b = view.get();
            if (b == '\n') break;
            if (b != '\r') baos.write(b);
        }
        byte[] bytes = baos.toByteArray();
        return bytes.length == 0 ? null : new String(bytes, StandardCharsets.UTF_8);
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  DISPLAY
    // ─────────────────────────────────────────────────────────────────────────
    private void printTimeline(PriorityQueue<LogEvent> timeline, String query) {
        System.out.println();
        System.out.println("+--------------------------------------------------------------------+");
        System.out.printf("| RECONSTRUCTED LINEAR FLOW | query: %-30s|%n", truncate(query, 30));
        System.out.println("+--------------------------------------------------------------------+");
        System.out.printf("%-23s | %-5s | %-12s | %-28s | %s%n",
            "Timestamp", "Level", "Thread", "Logger", "Message");
        System.out.println("-".repeat(150));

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
                    System.out.printf("%-23s   %-5s   %-12s%n", "", "", "-- " + th + " --");
                prevThread = th;
            }
            System.out.printf("%-23s | %-5s | %-12s | %-28s | %s%n",
                e.timestamp().format(FORMATTER),
                truncate(e.level(), 5),
                truncate(th, 12),
                truncate(e.logger(), 28),
                e.message());
        }

        System.out.println("-".repeat(150));
        System.out.printf("Total: %d event(s)%s%n",
            sorted.size(),
            sorted.size() >= MAX_TIMELINE_EVENTS ? "  <- limit reached" : "");
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  HTML REPORT
    // ─────────────────────────────────────────────────────────────────────────
    private void saveHtmlReport(List<LogEvent> raw, String query,
                                 BridgeTraceBuilder.Result bridges, Map<String, List<LogEvent>> bySession) {
        // Deduplicate
        List<LogEvent> sorted = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        for (LogEvent e : raw) {
            String k = e.timestamp() + "|" + e.message().substring(0, Math.min(80, e.message().length()));
            if (seen.add(k)) sorted.add(e);
        }

        String safeQuery = query.trim().replaceAll("[^a-zA-Z0-9_-]", "_");
        safeQuery = safeQuery.length() > 40 ? safeQuery.substring(0, 40) : safeQuery;

        // Save to /db if writable (Docker mount), else current directory
        Path dbPath = Path.of("/db");
        Path outDir = (Files.isWritable(dbPath)) ? dbPath : Path.of(".");
        String filename = "logflow-report-" + safeQuery + ".html";
        Path outFile = outDir.resolve(filename);

        StringBuilder sb = new StringBuilder();
        sb.append("<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n<meta charset=\"UTF-8\">\n");
        sb.append("<title>LogFlow Report - ").append(escapeHtml(query)).append("</title>\n");
        sb.append("<style>\n");
        sb.append("* { margin: 0; padding: 0; box-sizing: border-box; }\n");
        sb.append("body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; ");
        sb.append("background: #0d1117; color: #c9d1d9; padding: 20px; }\n");
        sb.append("h1 { font-size: 20px; font-weight: 600; margin-bottom: 8px; color: #58a6ff; }\n");
        sb.append(".meta { color: #8b949e; font-size: 13px; margin-bottom: 24px; }\n");
        sb.append(".thread-group { margin-bottom: 16px; }\n");
        sb.append(".thread-header { font-weight: 600; font-size: 14px; color: #f0883e; ");
        sb.append("padding: 8px 12px; background: #161b22; border-radius: 6px 6px 0 0; ");
        sb.append("border: 1px solid #30363d; border-bottom: none; }\n");
        sb.append("table { width: 100%; border-collapse: collapse; font-size: 12px; ");
        sb.append("border: 1px solid #30363d; border-radius: 0 0 6px 6px; overflow: hidden; }\n");
        sb.append("th { background: #161b22; color: #8b949e; font-weight: 600; ");
        sb.append("padding: 6px 10px; text-align: left; border-bottom: 1px solid #30363d; ");
        sb.append("white-space: nowrap; }\n");
        sb.append("td { padding: 4px 10px; border-bottom: 1px solid #21262d; ");
        sb.append("vertical-align: top; }\n");
        sb.append("tr:last-child td { border-bottom: none; }\n");
        sb.append("tr:hover td { background: #1c2128; }\n");
        sb.append(".ts { color: #7ee787; white-space: nowrap; font-family: 'SFMono-Regular', Consolas, monospace; }\n");
        sb.append(".level { font-weight: 600; }\n");
        sb.append(".level-INFO { color: #58a6ff; }\n");
        sb.append(".level-DEBUG { color: #8b949e; }\n");
        sb.append(".level-WARN { color: #d29922; }\n");
        sb.append(".level-ERROR { color: #f85149; }\n");
        sb.append(".thread { color: #f0883e; white-space: nowrap; font-family: 'SFMono-Regular', Consolas, monospace; }\n");
        sb.append(".logger { color: #b392f0; font-family: 'SFMono-Regular', Consolas, monospace; }\n");
        sb.append(".msg { color: #c9d1d9; font-family: 'SFMono-Regular', Consolas, monospace; font-size: 11px; max-width: 600px; }\n");
        sb.append(".msg-preview { cursor: pointer; color: #c9d1d9; }\n");
        sb.append(".msg-full { display: none; margin-top: 4px; padding: 6px; background: #161b22; border: 1px solid #30363d; border-radius: 4px; white-space: pre-wrap; word-break: break-all; font-size: 11px; max-height: 300px; overflow-y: auto; }\n");
        sb.append(".msg-expand { color: #58a6ff; cursor: pointer; font-size: 10px; margin-left: 4px; user-select: none; }\n");
        sb.append(".msg-expand:hover { text-decoration: underline; }\n");
        sb.append(".file-link { color: #484f58; text-decoration: none; font-family: 'SFMono-Regular', Consolas, monospace; font-size: 11px; }\n");
        sb.append(".file-link:hover { color: #58a6ff; text-decoration: underline; }\n");
        sb.append(".offset { color: #484f58; font-family: 'SFMono-Regular', Consolas, monospace; font-size: 10px; }\n");
        sb.append(".footer { margin-top: 16px; color: #8b949e; font-size: 13px; }\n");
        sb.append(".reason-SEED td:first-child { box-shadow: inset 3px 0 0 #f0883e; }\n");
        sb.append(".reason-RELATED_EXPANSION td:first-child { box-shadow: inset 3px 0 0 #b392f0; }\n");
        sb.append(".reason-ASYNC_BRIDGE td:first-child { box-shadow: inset 3px 0 0 #7ee787; }\n");
        sb.append(".causal-trace { margin-bottom: 20px; padding: 12px; background: #161b22; ");
        sb.append("border: 1px solid #30363d; border-radius: 6px; }\n");
        sb.append(".causal-trace h2 { font-size: 15px; color: #58a6ff; margin-bottom: 8px; }\n");
        sb.append(".causal-trace ol { margin-left: 20px; font-size: 13px; }\n");
        sb.append(".causal-trace li { margin-bottom: 4px; }\n");
        sb.append(".causal-trace a { color: #7ee787; text-decoration: none; }\n");
        sb.append(".causal-trace a:hover { text-decoration: underline; }\n");
        sb.append(".bridge-via { color: #8b949e; font-size: 11px; margin-left: 6px; }\n");
        sb.append(".seed-badge { background: #f0883e; color: #0d1117; font-size: 10px; padding: 1px 5px; ");
        sb.append("border-radius: 3px; margin-left: 6px; font-weight: 600; }\n");
        sb.append("</style>\n");
        sb.append("<script>\n");
        sb.append("function toggleMsg(id) {\n");
        sb.append("  var full = document.getElementById(id);\n");
        sb.append("  var preview = full.previousElementSibling;\n");
        sb.append("  var btn = full.nextElementSibling;\n");
        sb.append("  if (full.style.display === 'block') {\n");
        sb.append("    full.style.display = 'none';\n");
        sb.append("    preview.style.display = 'inline';\n");
        sb.append("    btn.textContent = '[+]';\n");
        sb.append("  } else {\n");
        sb.append("    full.style.display = 'block';\n");
        sb.append("    preview.style.display = 'none';\n");
        sb.append("    btn.textContent = '[-]';\n");
        sb.append("  }\n");
        sb.append("}\n");
        sb.append("</script>\n");
        sb.append("</head>\n<body>\n");

        sb.append("<h1>LogFlow Report: ").append(escapeHtml(query)).append("</h1>\n");
        sb.append("<div class=\"meta\">").append(sorted.size()).append(" events</div>\n");

        if (!bridges.edges().isEmpty()) {
            appendCausalTracePanel(sb, bridges, bySession);
        }

        // Group by thread
        String prevThread = null;
        List<LogEvent> threadGroup = new ArrayList<>();
        for (LogEvent e : sorted) {
            String th = e.thread();
            if (prevThread != null && !th.equals(prevThread)) {
                appendThreadTable(sb, prevThread, threadGroup);
                threadGroup.clear();
            }
            threadGroup.add(e);
            prevThread = th;
        }
        if (!threadGroup.isEmpty()) {
            appendThreadTable(sb, prevThread, threadGroup);
        }

        sb.append("<div class=\"footer\">Total: ").append(sorted.size()).append(" event(s)</div>\n");
        sb.append("</body>\n</html>");

        try {
            Files.writeString(outFile, sb.toString(), StandardCharsets.UTF_8);
            System.out.println("  [Report] saved as " + outFile.toAbsolutePath().toString().replace('\\', '/'));
        } catch (IOException e) {
            System.err.println("  [Report] failed to write: " + e.getMessage());
        }
    }

    private void appendCausalTracePanel(StringBuilder sb, BridgeTraceBuilder.Result bridges, Map<String, List<LogEvent>> bySession) {
        Map<String, BridgeTraceBuilder.Edge> incomingEdge = new HashMap<>();
        for (BridgeTraceBuilder.Edge e : bridges.edges()) incomingEdge.put(e.toSessionId(), e);

        sb.append("<div class=\"causal-trace\">\n<h2>Causal Trace</h2>\n<ol>\n");
        for (String sessionId : bridges.orderedSessionIds()) {
            List<LogEvent> events = bySession.get(sessionId);
            if (events == null || events.isEmpty()) continue;
            String threadName = events.get(0).thread();
            String anchor = sanitizeAnchor(threadName);

            sb.append("<li><a href=\"#thread-").append(anchor).append("\">")
              .append(escapeHtml(threadName)).append("</a>");
            BridgeTraceBuilder.Edge incoming = incomingEdge.get(sessionId);
            if (incoming != null) {
                sb.append(" <span class=\"bridge-via\">via ").append(escapeHtml(incoming.idType()))
                  .append("=").append(escapeHtml(incoming.idValue())).append("</span>");
            }
            if (bridges.seedSessionIds().contains(sessionId)) {
                sb.append(" <span class=\"seed-badge\">SEED</span>");
            }
            sb.append("</li>\n");
        }
        sb.append("</ol>\n</div>\n");
    }

    private String sanitizeAnchor(String s) {
        return (s == null ? "" : s).replaceAll("[^a-zA-Z0-9_-]", "_");
    }

    private void appendThreadTable(StringBuilder sb, String thread, List<LogEvent> events) {
        sb.append("<div class=\"thread-group\" id=\"thread-").append(sanitizeAnchor(thread)).append("\">\n");
        sb.append("<div class=\"thread-header\">").append(escapeHtml(thread)).append("</div>\n");
        sb.append("<table>\n");
        sb.append("<tr><th>Timestamp</th><th>Level</th><th>Logger</th><th>Message</th><th>File</th></tr>\n");

        int rowIdx = 0;
        for (LogEvent e : events) {
            String msg = e.message();
            String msgEscaped = escapeHtml(msg);
            String rowId = "m" + rowIdx++;
            String reasonClass = (e.reason() != null) ? " reason-" + e.reason().name() : "";

            sb.append("<tr class=\"").append(reasonClass.trim()).append("\">\n");
            sb.append("<td class=\"ts\">").append(e.timestamp().format(FORMATTER)).append("</td>\n");
            String lvl = e.level();
            sb.append("<td class=\"level level-").append(lvl).append("\">").append(escapeHtml(lvl)).append("</td>\n");
            sb.append("<td class=\"logger\">").append(escapeHtml(e.logger())).append("</td>\n");

            // Message: preview + expandable full text
            sb.append("<td class=\"msg\">");
            if (msgEscaped.length() > 200) {
                String preview = msgEscaped.substring(0, 180) + "...";
                sb.append("<span class=\"msg-preview\" onclick=\"toggleMsg('").append(rowId).append("')\">")
                  .append(preview).append("</span>")
                  .append("<span id=\"").append(rowId).append("\" class=\"msg-full\">").append(msgEscaped).append("</span>")
                  .append("<span class=\"msg-expand\" onclick=\"toggleMsg('").append(rowId).append("')\">[+]</span>");
            } else {
                sb.append(msgEscaped);
            }
            sb.append("</td>\n");

            // File link + offset (use hostLogDir so links work on host)
            String absPath = Path.of(hostLogDir, e.fileName()).toAbsolutePath().toString();
            String fileUri = "file:///" + absPath.replace('\\', '/');
            sb.append("<td><a class=\"file-link\" href=\"").append(fileUri).append("\">")
              .append(escapeHtml(e.fileName())).append("</a>")
              .append("<br><span class=\"offset\">@").append(e.offset()).append("</span></td>\n");
            sb.append("</tr>\n");
        }
        sb.append("</table>\n</div>\n");
    }

    private String escapeHtml(String s) {
        if (s == null) return "";
        return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
                .replace("\"", "&quot;").replace("'", "&#39;");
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
            }

            return new LogEvent(ts, thread, level, logger, message, fileName, offset, null, null);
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
    //  LINEAR SCAN  —  fallback for terms not in the index or token search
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
                                  if (e != null) timeline.add(e.withReason(LogEvent.Reason.SEED));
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
    //  Checks (in order):
    //    1. JSON array marker `[{` before the ID → secondary (bulk list response)
    //    2. Many commas before the ID → secondary (table row)
    //    3. Otherwise → primary
    // ─────────────────────────────────────────────────────────────────────────
    private static final int BULK_COMMA_THRESHOLD = 8;

    private boolean isPrimaryHit(String line, String searchedId) {
        if (line == null) return false;
        int idPos = line.indexOf(searchedId);
        if (idPos < 0) return false;

        // 1. JSON array marker before the ID → bulk list response
        int jsonArrayStart = line.indexOf("[{");
        if (jsonArrayStart >= 0 && jsonArrayStart < idPos) {
            return false;
        }

        // 2. Count commas before the ID; many commas = ID inside a table row / list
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
            if (!searchedId.isEmpty() && e.message().contains(searchedId)) trimmed.add(e);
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

        System.out.printf("    [Trim] %,d events -> %,d (batch job; showing start, ID hits, end)%n",
            events.size(), deduped.size());
        return deduped;
    }

    /**
     * "Default Executor-thread-5483" → "thread-5483"
     * "http-nio-8080-exec-5"        → "http-exec-5"
     * "async-worker-1"              → "async-1"
     * "scheduler-1"                 → "sched-1"
     */
    private String shortThread(String thread) {
        int idx = thread.lastIndexOf("thread-");
        if (idx >= 0) {
            String prefix = idx > 6 ? thread.substring(0, Math.min(idx, 4)) : "";
            return prefix + thread.substring(idx);
        }
        // Try to match common thread name patterns
        Matcher m = SHORT_THREAD_PATTERN.matcher(thread);
        if (m.find()) {
            String shortName = m.group(1) + "-" + m.group(2);
            return shortName.length() <= 12 ? shortName : shortName.substring(0, 10) + "..";
        }
        return thread.length() > 15 ? thread.substring(0, 6) + "…" + thread.substring(thread.length() - 4) : thread;
    }
    private static final Pattern SHORT_THREAD_PATTERN = Pattern.compile(
        "(http|async|sched|task|pool|worker|batch|admin|default)[^\\d]*(\\d+)",
        Pattern.CASE_INSENSITIVE
    );

    private String truncate(String s, int len) {
        if (s == null) return "";
        return s.length() > len ? s.substring(0, len - 2) + ".." : s;
    }
}
