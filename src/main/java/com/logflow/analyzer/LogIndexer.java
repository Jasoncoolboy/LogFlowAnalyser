package com.logflow.analyzer;

import org.rocksdb.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.regex.*;

/**
 * LogIndexer — builds a RocksDB key-value index over one or more log directories.
 *
 * WHAT GETS INDEXED (every line type handled):
 *
 *  A) Timestamp lines (standard format):
 *       2026-06-09 09:10:30,430  INFO  [Default Executor-thread-127]  Logger: Message
 *     → Scanned for UUIDs, numeric IDs, and application numbers.
 *       Stored as  id → "filename:byteOffset"
 *
 *  B) Multi-line ResponseLogging continuation lines (los-log format):
 *       The line immediately after "ResponseLogging: " is blank.
 *       Subsequent lines carry:  "===== Response =====" / "Headers:" / "Body:" / JSON body
 *     → Structural noise lines skipped entirely.
 *     → Body content lines (e.g. case-list JSON) are scanned for IDs, but
 *       stored with the PARENT ResponseLogging timestamp's byte offset so that
 *       TraceReconstructor reads the right thread/timestamp context.
 *
 *  C) http_request logs (special treatment, unchanged from before):
 *     → "Before request [" lines skipped (duplicates).
 *     → For REQUEST DATA lines: only the URL portion is scanned.
 *
 * NOISE FILTERS applied during indexing:
 *   1. Unix epoch timestamps  \b1[5-9]\d{8}\b   (e.g. 1780966718 from UserDTO dates)
 *   2. Calendar date 8-digits \b(?:19|20|99)\d{6}\b (e.g. 20230901 from config fields)
 *   3. "Before request [" lines in http_request files (duplicate of REQUEST DATA)
 *   4. http_request URL-only scanning (skips 2KB user JSON block per request)
 *   5. ResponseLogging structural lines: "===== Response =====", "Headers:", "Body:",
 *      "  Request-Type:", "  X-Total-Count:", "  Link:"
 *
 * ID PATTERNS (ID_PATTERN):
 *   • Standard UUID        [a-f0-9]{8}-{4}-{4}-{4}-{12}
 *   • Numeric ID           \b\d{6,15}\b            (case no, IC no, CIF no, etc.)
 *   • Application number   \b\d{9}[A-Z]\d{10}\b   (e.g. 008202662C4000001305)
 */
public class LogIndexer {

    // ──────────────────────────────────────────────────────────────────────
    //  ID extraction pattern
    // ──────────────────────────────────────────────────────────────────────
    private static final Pattern ID_PATTERN = Pattern.compile(
        "([a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12})" +  // UUID
        "|(\\b\\d{6,15}\\b)"                                                   +  // Numeric
        "|(\\b\\d{9}[A-Z]\\d{10}\\b)",                                          // Application no
        Pattern.CASE_INSENSITIVE
    );

    // ──────────────────────────────────────────────────────────────────────
    //  Noise filters — package-visible so TraceReconstructor mirrors them
    // ──────────────────────────────────────────────────────────────────────
    static final Pattern EPOCH_TIMESTAMP  = Pattern.compile("\\b1[5-9]\\d{8}\\b");
    static final Pattern CALENDAR_DATE_8D = Pattern.compile("\\b(?:19|20|99)\\d{6}\\b");

    // ──────────────────────────────────────────────────────────────────────
    //  http_request log special handling
    // ──────────────────────────────────────────────────────────────────────
    private static final String  BEFORE_REQUEST_MARKER = "Before request [";
    private static final Pattern HTTP_URL_EXTRACT = Pattern.compile(
        "REQUEST DATA: ((?:GET|POST|PUT|DELETE|PATCH|HEAD) [^,]+)"
    );

    // ──────────────────────────────────────────────────────────────────────
    //  Multi-line ResponseLogging: structural lines to skip entirely
    //
    //  These are the fixed lines emitted by Spring's ResponseLogging filter
    //  in los-log files. They carry no IDs and no thread context.
    //
    //  Example multi-line response block:
    //    2026-06-09 09:10:29,763 DEBUG [thread-135] ResponseLogging:    ← timestamp line
    //    ===== Response =====                                            ← SKIP
    //    Headers:                                                        ← SKIP
    //      Request-Type: GET                                             ← SKIP
    //    Body:                                                           ← SKIP
    //    [{...JSON with caseNo, UUIDs, etc...}]                         ← SCAN (use parent offset)
    // ──────────────────────────────────────────────────────────────────────
    private static final Set<String> RESPONSE_BLOCK_NOISE_EXACT = Set.of(
        "===== Response =====",
        "Headers:",
        "Body:"
    );
    private static final String[] RESPONSE_BLOCK_NOISE_PREFIX = {
        "  Request-Type:",
        "  X-Total-Count:",
        "  Link:"
    };

    private static final int BATCH_FLUSH_THRESHOLD = 100_000;

    private final RocksDB       db;
    private final WriteOptions  writeOptions;
    private final AtomicInteger filesCompleted = new AtomicInteger(0);
    private final AtomicLong    bytesProcessed = new AtomicLong(0);
    private int  totalFiles;
    private long totalBytes;

    // ──────────────────────────────────────────────────────────────────────
    //  Construction / lifecycle
    // ──────────────────────────────────────────────────────────────────────
    public LogIndexer(String dbPath) throws RocksDBException {
        RocksDB.loadLibrary();
        Options options = new Options()
            .setCreateIfMissing(true)
            .setMergeOperator(new StringAppendOperator(','))
            .setWriteBufferSize(256L * 1024 * 1024)
            .setMaxWriteBufferNumber(4)
            .setTargetFileSizeBase(128L * 1024 * 1024)
            .setDisableAutoCompactions(true);
        this.db           = RocksDB.open(options, dbPath);
        this.writeOptions = new WriteOptions().setDisableWAL(true);
    }

    public boolean hasExistingIndex() {
        try (RocksIterator it = db.newIterator()) {
            it.seekToFirst();
            return it.isValid();
        }
    }

    // ──────────────────────────────────────────────────────────────────────
    //  TWO getLocations VARIANTS — chosen based on caller intent
    // ──────────────────────────────────────────────────────────────────────

    /**
     * PRIMARY SEARCH variant — used for the user's own query term.
     * Always returns something if the key exists (up to {@code cap} entries).
     * Never returns null just because the ID is frequent.
     */
    public String getLocationsCapped(String id, int cap) throws RocksDBException {
        byte[] val = db.get(id.getBytes(StandardCharsets.UTF_8));
        if (val == null) return null;
        int commas = 0;
        for (int i = 0; i < val.length; i++) {
            if (val[i] == ',') {
                commas++;
                if (commas >= cap) {
                    return new String(val, 0, i, StandardCharsets.UTF_8);
                }
            }
        }
        return new String(val, StandardCharsets.UTF_8);
    }

    /**
     * EXPANSION variant — used for async/chain IDs discovered during search.
     * Returns null if the ID has >= maxEntries locations ("too common" noise guard).
     */
    public String getLocations(String id, int maxEntries) throws RocksDBException {
        byte[] val = db.get(id.getBytes(StandardCharsets.UTF_8));
        if (val == null) return null;
        int commas = 0;
        for (byte b : val) {
            if (b == ',') {
                commas++;
                if (commas >= maxEntries) return null;
            }
        }
        return new String(val, StandardCharsets.UTF_8);
    }

    // ──────────────────────────────────────────────────────────────────────
    //  INDEXING — entry point
    // ──────────────────────────────────────────────────────────────────────
    public void indexDirectory(String dirPath) throws IOException, InterruptedException {
        File folder = new File(dirPath);
        File[] files = folder.listFiles(
            (dir, name) -> name.endsWith(".log") || name.endsWith(".txt"));

        if (files == null || files.length == 0) {
            System.out.println("No log files found in: " + dirPath);
            return;
        }

        totalFiles = files.length;
        totalBytes = Arrays.stream(files).mapToLong(File::length).sum();
        System.out.printf("Indexing %d files (%.1f GB)...%n",
            totalFiles, totalBytes / (1024.0 * 1024 * 1024));

        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (File file : files) futures.add(executor.submit(() -> indexFile(file)));

            while (true) {
                boolean allDone = futures.stream().allMatch(Future::isDone);
                int done   = filesCompleted.get();
                long bytes = bytesProcessed.get();
                System.out.printf("  [%d/%d files | %.1f/%.1f GB | %.0f%%]%n",
                    done, totalFiles,
                    bytes        / (1024.0 * 1024 * 1024),
                    totalBytes   / (1024.0 * 1024 * 1024),
                    totalBytes == 0 ? 0 : 100.0 * bytes / totalBytes);
                if (allDone) break;
                Thread.sleep(5_000);
            }
            for (Future<?> f : futures) {
                try { f.get(); } catch (ExecutionException e) {
                    System.err.println("Worker error: " + e.getCause().getMessage());
                }
            }
        }

        System.out.println("Compacting index...");
        try { db.compactRange(); }
        catch (RocksDBException e) { System.err.println("Compaction warning: " + e.getMessage()); }
        System.out.println("Index ready.");
    }

    // ──────────────────────────────────────────────────────────────────────
    //  Per-file indexing
    // ──────────────────────────────────────────────────────────────────────
    private void indexFile(File file) {
        boolean isHttpLog = file.getName().contains("http_request");
        Map<String, StringBuilder> localMap = new HashMap<>();
        long fileOffset           = 0;
        long lastTimestampOffset  = 0;  // byte offset of the most recent timestamp line
        long lineCount            = 0;
        long skippedNoise         = 0;

        try (BufferedReader br = new BufferedReader(
                new FileReader(file, StandardCharsets.UTF_8), 65_536)) {
            String line;
            while ((line = br.readLine()) != null) {

                // ── HTTP log: skip "Before request [" duplicate lines ──────
                if (isHttpLog && line.contains(BEFORE_REQUEST_MARKER)) {
                    fileOffset += line.length() + 1;
                    skippedNoise++; lineCount++;
                    continue;
                }

                // ── Detect whether this is a timestamp line or continuation ──
                boolean isTimestampLine = hasTimestamp(line);

                if (!isTimestampLine) {
                    // ────────────────────────────────────────────────────────
                    //  CONTINUATION LINE (part of multi-line ResponseLogging,
                    //  SQL query dump, or any other non-timestamped content)
                    // ────────────────────────────────────────────────────────

                    // 1. Skip pure structural noise — no IDs possible here
                    if (isResponseBlockNoise(line)) {
                        fileOffset += line.length() + 1;
                        skippedNoise++; lineCount++;
                        continue;
                    }

                    // 2. Scan for IDs but record the PARENT timestamp's offset.
                    //    This ensures TraceReconstructor reads the thread context
                    //    correctly regardless of which body line contained the ID.
                    String locationEntry = file.getName() + ":" + lastTimestampOffset;
                    Matcher m = ID_PATTERN.matcher(line);
                    while (m.find()) {
                        String id = m.group();
                        if (id == null || id.isEmpty()) continue;
                        if (EPOCH_TIMESTAMP.matcher(id).matches())  { skippedNoise++; continue; }
                        if (CALENDAR_DATE_8D.matcher(id).matches()) { skippedNoise++; continue; }
                        localMap.computeIfAbsent(id, k -> new StringBuilder())
                                .append(",").append(locationEntry);
                    }

                    fileOffset += line.length() + 1;
                    lineCount++;

                    if (localMap.size() >= BATCH_FLUSH_THRESHOLD) {
                        flushBatch(localMap);
                        localMap.clear();
                    }
                    continue;
                }

                // ────────────────────────────────────────────────────────────
                //  TIMESTAMP LINE — normal processing path
                // ────────────────────────────────────────────────────────────
                lastTimestampOffset = fileOffset; // update parent offset tracker

                // Choose what to scan (http_request: URL only; los-log: full line)
                String scanTarget;
                if (isHttpLog) {
                    Matcher um = HTTP_URL_EXTRACT.matcher(line);
                    scanTarget = um.find() ? um.group(1) : line;
                } else {
                    scanTarget = line;
                }

                String locationEntry = file.getName() + ":" + fileOffset;
                Matcher m = ID_PATTERN.matcher(scanTarget);
                while (m.find()) {
                    String id = m.group();
                    if (id == null || id.isEmpty()) continue;
                    if (EPOCH_TIMESTAMP.matcher(id).matches())  { skippedNoise++; continue; }
                    if (CALENDAR_DATE_8D.matcher(id).matches()) { skippedNoise++; continue; }
                    localMap.computeIfAbsent(id, k -> new StringBuilder())
                            .append(",").append(locationEntry);
                }

                fileOffset += line.length() + 1;
                lineCount++;

                if (localMap.size() >= BATCH_FLUSH_THRESHOLD) {
                    flushBatch(localMap);
                    localMap.clear();
                }
            }
        } catch (IOException e) {
            System.err.println("Error reading " + file.getName() + ": " + e.getMessage());
        }

        if (!localMap.isEmpty()) flushBatch(localMap);
        filesCompleted.incrementAndGet();
        bytesProcessed.addAndGet(file.length());
        System.out.printf("  [Done] %-45s  lines=%,d  noise=%,d%n",
            file.getName(), lineCount, skippedNoise);
    }

    // ──────────────────────────────────────────────────────────────────────
    //  Helpers
    // ──────────────────────────────────────────────────────────────────────

    /**
     * Fast check: does this line start with a log timestamp?
     * Pattern: "20YY-MM-DD HH:mm"
     */
    private static boolean hasTimestamp(String line) {
        return line.length() > 16
            && line.charAt(0)  == '2'
            && line.charAt(1)  == '0'
            && line.charAt(4)  == '-'
            && line.charAt(7)  == '-'
            && line.charAt(10) == ' '
            && line.charAt(13) == ':';
    }

    /**
     * Returns true for ResponseLogging structural lines that carry no IDs
     * and should be skipped entirely to save index space and lookup noise.
     */
    private static boolean isResponseBlockNoise(String line) {
        String trimmed = line.trim();
        if (RESPONSE_BLOCK_NOISE_EXACT.contains(trimmed)) return true;
        for (String prefix : RESPONSE_BLOCK_NOISE_PREFIX) {
            if (line.startsWith(prefix)) return true;
        }
        return false;
    }

    private void flushBatch(Map<String, StringBuilder> localMap) {
        try (WriteBatch batch = new WriteBatch()) {
            for (Map.Entry<String, StringBuilder> entry : localMap.entrySet()) {
                byte[] key = entry.getKey().getBytes(StandardCharsets.UTF_8);
                String val = entry.getValue().substring(1); // strip leading ","
                batch.merge(key, val.getBytes(StandardCharsets.UTF_8));
            }
            db.write(writeOptions, batch);
        } catch (RocksDBException e) {
            System.err.println("RocksDB batch error: " + e.getMessage());
        }
    }

    public void close() {
        writeOptions.close();
        db.close();
    }
}