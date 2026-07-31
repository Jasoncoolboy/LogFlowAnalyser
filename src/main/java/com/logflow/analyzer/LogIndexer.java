package com.logflow.analyzer;

import org.rocksdb.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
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
 *     For non-http_request files, each such line also feeds three additional
 *     namespaces (see below): the thread-history index, the named/typed ID
 *     index, and the free-text token index.
 *
 *  B) Multi-line ResponseLogging continuation lines (los-log format):
 *       The line immediately after "ResponseLogging: " is blank.
 *       Subsequent lines carry:  "===== Response =====" / "Headers:" / "Body:" / JSON body
 *     → Structural noise lines skipped entirely.
 *     → Body content lines (e.g. case-list JSON) are scanned for IDs (both the
 *       generic pattern and named/typed patterns), but stored with the PARENT
 *       ResponseLogging timestamp's byte offset so TraceReconstructor reads the
 *       right thread/timestamp context.
 *
 *  C) http_request logs (special treatment, unchanged from before):
 *     → "Before request [" lines skipped (duplicates).
 *     → For REQUEST DATA lines: only the URL portion is scanned for the generic
 *       ID pattern. Thread/typed-ID/token indexing is deliberately skipped for
 *       this file type (absent from real usage today, and its 2KB user-JSON
 *       blob per request would otherwise flood the token index for no benefit).
 *
 * NOISE FILTERS applied during indexing:
 *   1. Unix epoch timestamps  \b1[5-9]\d{8}\b   (e.g. 1780966718 from UserDTO dates)
 *   2. Calendar date 8-digits \b(?:19|20|99)\d{6}\b (e.g. 20230901 from config fields)
 *   3. "Before request [" lines in http_request files (duplicate of REQUEST DATA)
 *   4. http_request URL-only scanning (skips 2KB user JSON block per request)
 *   5. ResponseLogging structural lines: "===== Response =====", "Headers:", "Body:",
 *      "  Request-Type:", "  X-Total-Count:", "  Link:"
 *
 * ID PATTERNS:
 *   • Generic (ID_PATTERN, unchanged) — UUID | 6-15 digit number | application
 *     number — feeds the bare-value "V" namespace only, a strict superset of
 *     today's recall regardless of what named types exist.
 *   • Named/typed (IdExtractor, config-driven, see id-patterns.json) — feeds
 *     both the "V" namespace (deduplicated against the generic pass) and the
 *     "T" (typed) namespace, enabling safe chain expansion across many more ID
 *     types than the old UUID/application-number-only expansion, without
 *     cross-type collisions.
 *
 * ROCKSDB KEY NAMESPACES — every key is "&lt;TAG&gt;&lt;SEP&gt;..." where SEP
 * (0x1F, ASCII Unit Separator) never appears in log-derived text, so no tag can
 * ever be a byte-prefix of another:
 *   V&lt;SEP&gt;value              -&gt; bare-value lookup (today's UX, unchanged)
 *   T&lt;SEP&gt;type&lt;SEP&gt;value      -&gt; typed lookup for safe chain expansion
 *   TH&lt;SEP&gt;threadName          -&gt; full cross-file thread history
 *   TOK&lt;SEP&gt;token              -&gt; free-text token postings
 *   SV                        -&gt; schema version marker (migration guard)
 * The per-file manifest used for incremental indexing (namespace "MF") lives in
 * {@link SourceFileManifest}. Postings values keep the existing
 * "file:offset,file:offset,..." CSV format regardless of namespace, so all
 * existing parsing in TraceReconstructor is untouched.
 */
public class LogIndexer {

    // ──────────────────────────────────────────────────────────────────────
    //  Generic ID extraction pattern — feeds the bare-value "V" namespace only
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

    // ──────────────────────────────────────────────────────────────────────
    //  RocksDB key namespaces
    // ──────────────────────────────────────────────────────────────────────
    // Built from a hex literal (not a char literal/escape) so no raw control
    // byte or escaping ambiguity can ever land in this source file.
    private static final char NS_SEP = (char) 0x1F;

    private static final String NS_VALUE  = "V";
    private static final String NS_TYPED  = "T";
    private static final String NS_THREAD = "TH";
    private static final String NS_TOKEN  = "TOK";

    private static final String CURRENT_SCHEMA_VERSION = "2";
    private static final byte[] SCHEMA_VERSION_KEY = "SV".getBytes(StandardCharsets.UTF_8);

    private static String vKey(String value)              { return NS_VALUE + NS_SEP + value; }
    private static String tKey(String type, String value) { return NS_TYPED + NS_SEP + type + NS_SEP + value; }
    private static String thKey(String thread)             { return NS_THREAD + NS_SEP + thread; }
    private static String tokKey(String token)             { return NS_TOKEN + NS_SEP + token; }

    // ──────────────────────────────────────────────────────────────────────
    //  Fields
    // ──────────────────────────────────────────────────────────────────────
    private RocksDB db; // not final: ensureSchemaCompatible() may destroy+reopen it
    private final Options      dbOptions;
    private final String       dbPath;
    private final WriteOptions writeOptions;         // WAL disabled — hot per-line merge writes
    private final WriteOptions durableWriteOptions;   // WAL enabled (default) — manifest/schema writes
    private final IdExtractor  idExtractor;
    private final AtomicInteger filesCompleted = new AtomicInteger(0);
    private final AtomicLong    bytesProcessed = new AtomicLong(0);
    private int  totalFiles;
    private long totalBytes;

    // ──────────────────────────────────────────────────────────────────────
    //  Construction / lifecycle
    // ──────────────────────────────────────────────────────────────────────
    public LogIndexer(String dbPath, IdExtractor idExtractor) throws RocksDBException {
        RocksDB.loadLibrary();
        this.dbPath = dbPath;
        this.idExtractor = idExtractor;
        this.dbOptions = new Options()
            .setCreateIfMissing(true)
            .setMergeOperator(new StringAppendOperator(','))
            .setWriteBufferSize(256L * 1024 * 1024)
            .setMaxWriteBufferNumber(4)
            .setTargetFileSizeBase(128L * 1024 * 1024)
            .setDisableAutoCompactions(true);
        this.db = RocksDB.open(dbOptions, dbPath);
        this.writeOptions = new WriteOptions().setDisableWAL(true);
        this.durableWriteOptions = new WriteOptions();
    }

    public boolean hasExistingIndex() {
        try (RocksIterator it = db.newIterator()) {
            it.seekToFirst();
            return it.isValid();
        }
    }

    // ──────────────────────────────────────────────────────────────────────
    //  Schema version / migration
    // ──────────────────────────────────────────────────────────────────────
    public enum SchemaCheckResult { FRESH, COMPATIBLE, REBUILT_INCOMPATIBLE }

    /**
     * Checks whether the on-disk index was built under the current key scheme.
     * A non-empty DB with no matching version marker predates the namespaced-key
     * scheme (or is some other mismatched version) and is destroyed and reopened
     * empty, so it can never be silently misread as if it were compatible.
     */
    public SchemaCheckResult ensureSchemaCompatible() throws RocksDBException {
        if (!hasExistingIndex()) return SchemaCheckResult.FRESH;

        byte[] v = db.get(SCHEMA_VERSION_KEY);
        if (v != null && CURRENT_SCHEMA_VERSION.equals(new String(v, StandardCharsets.UTF_8))) {
            return SchemaCheckResult.COMPATIBLE;
        }

        db.close();
        RocksDB.destroyDB(dbPath, dbOptions);
        db = RocksDB.open(dbOptions, dbPath);
        return SchemaCheckResult.REBUILT_INCOMPATIBLE;
    }

    /** Called only after a full index completes successfully — see indexDirectory(). */
    public void writeSchemaVersion() throws RocksDBException {
        db.put(durableWriteOptions, SCHEMA_VERSION_KEY, CURRENT_SCHEMA_VERSION.getBytes(StandardCharsets.UTF_8));
    }

    // ──────────────────────────────────────────────────────────────────────
    //  Lookups
    // ──────────────────────────────────────────────────────────────────────

    /**
     * PRIMARY SEARCH variant — used for the user's own query term.
     * Always returns something if the key exists (up to {@code cap} entries).
     * Never returns null just because the ID is frequent.
     */
    public String getLocationsCapped(String id, int cap) throws RocksDBException {
        return getCapped(vKey(id), cap);
    }

    /**
     * EXPANSION variant — used for chain-expanded bare values discovered during search.
     * Returns null if the ID has &gt;= maxEntries locations ("too common" noise guard).
     */
    public String getLocations(String id, int maxEntries) throws RocksDBException {
        return getWithGuard(vKey(id), maxEntries);
    }

    /** Typed lookup — used once an ID's named type is known, avoiding cross-type collisions. */
    public String getLocationsTyped(String idType, String idValue, int maxEntries) throws RocksDBException {
        return getWithGuard(tKey(idType, idValue), maxEntries);
    }

    /** Full cross-file history for a thread name (see ThreadLifecycle for session splitting). */
    public String getThreadLocations(String threadName, int cap) throws RocksDBException {
        return getWithGuard(thKey(threadName), cap);
    }

    /** Free-text token postings. */
    public String getTokenLocations(String token, int cap) throws RocksDBException {
        return getWithGuard(tokKey(token), cap);
    }

    private String getCapped(String key, int cap) throws RocksDBException {
        byte[] val = db.get(key.getBytes(StandardCharsets.UTF_8));
        if (val == null) return null;
        int commas = 0;
        for (int i = 0; i < val.length; i++) {
            if (val[i] == ',') {
                commas++;
                if (commas >= cap) return new String(val, 0, i, StandardCharsets.UTF_8);
            }
        }
        return new String(val, StandardCharsets.UTF_8);
    }

    private String getWithGuard(String key, int maxEntries) throws RocksDBException {
        byte[] val = db.get(key.getBytes(StandardCharsets.UTF_8));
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
    //  INDEXING — entry points
    // ──────────────────────────────────────────────────────────────────────

    /** Full rebuild: (re)indexes every file from byte 0, regardless of manifest state. */
    public void indexDirectory(String dirPath) throws IOException, InterruptedException, RocksDBException {
        File[] files = discoverFiles(dirPath);
        if (files == null || files.length == 0) return;

        List<File> all = Arrays.asList(files);
        Map<String, Long> zeroOffsets = new HashMap<>();
        for (File f : all) zeroOffsets.put(f.getName(), 0L);

        indexFileList(all, zeroOffsets);
        compactAndFinish();
    }

    /**
     * Incremental indexing (default path): compares each file's (size, mtime)
     * against the manifest recorded on the previous run. Unchanged files are
     * skipped entirely; new files are indexed from byte 0; grown files are
     * indexed only from their previous size onward; files that shrank or whose
     * size is unchanged but mtime differs are flagged for manual --reindex
     * rather than auto-corrected. See SourceFileManifest for the full policy.
     */
    public void indexDirectoryIncremental(String dirPath) throws IOException, InterruptedException, RocksDBException {
        File[] files = discoverFiles(dirPath);
        if (files == null) return;

        Map<String, SourceFileManifest.FileRecord> previous = SourceFileManifest.loadAll(db);
        Map<String, SourceFileManifest.FileRecord> current = new LinkedHashMap<>();
        Map<String, File> byName = new HashMap<>();
        for (File f : files) {
            current.put(f.getName(), new SourceFileManifest.FileRecord(f.length(), f.lastModified()));
            byName.put(f.getName(), f);
        }

        List<SourceFileManifest.PlanEntry> plan = SourceFileManifest.classify(previous, current);

        List<File> toIndex = new ArrayList<>();
        Map<String, Long> startOffsets = new HashMap<>();
        long newCount = 0, grownCount = 0, unchangedCount = 0, deletedCount = 0, anomalousCount = 0;

        for (SourceFileManifest.PlanEntry e : plan) {
            switch (e.status()) {
                case NEW -> {
                    newCount++;
                    toIndex.add(byName.get(e.fileName()));
                    startOffsets.put(e.fileName(), 0L);
                }
                case GROWN -> {
                    grownCount++;
                    toIndex.add(byName.get(e.fileName()));
                    startOffsets.put(e.fileName(), e.previous().size());
                }
                case UNCHANGED -> unchangedCount++;
                case DELETED -> {
                    deletedCount++;
                    SourceFileManifest.remove(db, durableWriteOptions, e.fileName());
                    System.out.printf("  [Deleted] %s - manifest entry removed (any stale postings are ignored safely at query time)%n", e.fileName());
                }
                case CHANGED_ANOMALOUS -> {
                    anomalousCount++;
                    System.out.printf("  [Warn] %s changed unexpectedly (shrank, or same size but different modified time). " +
                        "Skipping automatic partial re-index - run with --reindex to rebuild cleanly.%n", e.fileName());
                }
            }
        }

        System.out.printf("Plan: new=%d, grown=%d, unchanged=%d, deleted=%d, anomalous=%d%n",
            newCount, grownCount, unchangedCount, deletedCount, anomalousCount);

        if (toIndex.isEmpty()) {
            System.out.println("Nothing to index. All files unchanged.");
            return;
        }

        indexFileList(toIndex, startOffsets);
        compactAndFinish();
    }

    private void compactAndFinish() {
        System.out.println("Compacting index...");
        try { db.compactRange(); }
        catch (RocksDBException e) { System.err.println("Compaction warning: " + e.getMessage()); }
        System.out.println("Index ready.");
    }

    private File[] discoverFiles(String dirPath) {
        File folder = new File(dirPath);
        File[] files = folder.listFiles(
            (dir, name) -> name.endsWith(".log") || name.endsWith(".txt"));
        if (files == null || files.length == 0) {
            System.out.println("No log files found in: " + dirPath);
        }
        return files;
    }

    private void indexFileList(List<File> files, Map<String, Long> startOffsets) throws InterruptedException {
        totalFiles = files.size();
        totalBytes = files.stream().mapToLong(File::length).sum();
        filesCompleted.set(0);
        bytesProcessed.set(0);
        System.out.printf("Indexing %d file(s) (%.1f GB)...%n",
            totalFiles, totalBytes / (1024.0 * 1024 * 1024));

        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (File file : files) {
                long startOffset = startOffsets.getOrDefault(file.getName(), 0L);
                futures.add(executor.submit(() -> indexFileRange(file, startOffset)));
            }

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
    }

    // ──────────────────────────────────────────────────────────────────────
    //  Per-file indexing
    // ──────────────────────────────────────────────────────────────────────

    private static final class FileIndexState {
        long lastTimestampOffset;
        long lineCount = 0;
        long skippedNoise = 0;
        final Map<String, StringBuilder> localMap = new HashMap<>();
    }

    /**
     * Indexes {@code file} starting at {@code startOffset} (0 for a full index;
     * the file's previous size for an incremental GROWN-file delta). Runs as a
     * virtual-thread task, so it must not let any checked exception escape.
     */
    private void indexFileRange(File file, long startOffset) {
        boolean isHttpLog = file.getName().contains("http_request");
        FileIndexState st = new FileIndexState();
        st.lastTimestampOffset = startOffset;

        try (FileInputStream fis = new FileInputStream(file)) {
            if (startOffset > 0) {
                fis.getChannel().position(startOffset);
            }

            byte[] buf = new byte[1_048_576];
            ByteArrayOutputStream lineBuf = new ByteArrayOutputStream(4096);
            int bytesRead;
            long fileOffset = startOffset;
            long currentLineByteOffset = startOffset;

            while ((bytesRead = fis.read(buf)) != -1) {
                int lineStart = 0;
                for (int i = 0; i < bytesRead; i++) {
                    if (buf[i] == '\n') {
                        int lineEnd = (i > 0 && buf[i-1] == '\r') ? i - 1 : i;
                        lineBuf.write(buf, lineStart, lineEnd - lineStart);
                        String line = new String(lineBuf.toByteArray(), StandardCharsets.UTF_8);
                        lineBuf.reset();
                        long lineByteOffset = currentLineByteOffset;

                        processLogLine(line, lineByteOffset, isHttpLog, file.getName(), st);

                        if (st.localMap.size() >= BATCH_FLUSH_THRESHOLD) {
                            flushBatch(st.localMap);
                            st.localMap.clear();
                        }

                        lineStart = i + 1;
                        currentLineByteOffset = fileOffset + lineStart;
                    }
                }
                if (lineStart < bytesRead) {
                    lineBuf.write(buf, lineStart, bytesRead - lineStart);
                }
                fileOffset += bytesRead;
            }

            // Handle last line without trailing newline
            if (lineBuf.size() > 0) {
                String line = new String(lineBuf.toByteArray(), StandardCharsets.UTF_8);
                processLogLine(line, currentLineByteOffset, isHttpLog, file.getName(), st);
            }
        } catch (IOException e) {
            System.err.println("Error reading " + file.getName() + ": " + e.getMessage());
        }

        if (!st.localMap.isEmpty()) flushBatch(st.localMap);

        try {
            SourceFileManifest.put(db, durableWriteOptions, file.getName(),
                new SourceFileManifest.FileRecord(file.length(), file.lastModified()));
        } catch (RocksDBException e) {
            System.err.println("Manifest write warning for " + file.getName() + ": " + e.getMessage());
        }

        filesCompleted.incrementAndGet();
        bytesProcessed.addAndGet(Math.max(0, file.length() - startOffset));

        String fromSuffix = startOffset > 0 ? String.format("  (delta from offset %,d)", startOffset) : "";
        System.out.printf("  [Done] %-45s  lines=%,d  noise=%,d%s%n",
            file.getName(), st.lineCount, st.skippedNoise, fromSuffix);
    }

    /** Everything that happens once a single physical line has been read, for either a full or delta pass. */
    private void processLogLine(String line, long lineByteOffset, boolean isHttpLog, String fileName, FileIndexState st) {
        // ── HTTP log: skip "Before request [" duplicate lines ──
        if (isHttpLog && line.contains(BEFORE_REQUEST_MARKER)) {
            st.skippedNoise++; st.lineCount++;
            return;
        }

        boolean isTimestampLine = hasTimestamp(line);

        if (!isTimestampLine) {
            if (isResponseBlockNoise(line)) {
                st.skippedNoise++; st.lineCount++;
                return;
            }
            // Continuation/body lines (e.g. large ResponseLogging JSON blobs) only get
            // the cheap generic scan, not the ~60-pattern named/typed extraction below —
            // running that many regexes against multi-KB body lines is the dominant
            // indexing cost and named types are meant to disambiguate human-authored
            // message phrasing, which lives on timestamp lines, not raw JSON dumps.
            String locationEntry = fileName + ":" + st.lastTimestampOffset;
            extractGenericIds(line, locationEntry, st);
            st.lineCount++;
            return;
        }

        // ── TIMESTAMP LINE ───────────────────────────────────
        st.lastTimestampOffset = lineByteOffset;
        String locationEntry = fileName + ":" + lineByteOffset;

        String scanTarget;
        if (isHttpLog) {
            Matcher um = HTTP_URL_EXTRACT.matcher(line);
            scanTarget = um.find() ? um.group(1) : line;
        } else {
            scanTarget = line;
        }

        Set<String> written = extractGenericIds(scanTarget, locationEntry, st);

        if (!isHttpLog) {
            indexTypedThreadAndTokens(line, locationEntry, st, written);
        }

        st.lineCount++;
    }

    /** Generic UUID/numeric-ID/app-number scan (unchanged pattern) -> bare "V" namespace only. */
    private Set<String> extractGenericIds(String scanTarget, String locationEntry, FileIndexState st) {
        Set<String> found = new HashSet<>();
        Matcher m = ID_PATTERN.matcher(scanTarget);
        while (m.find()) {
            String id = m.group();
            if (id == null || id.isEmpty()) continue;
            if (EPOCH_TIMESTAMP.matcher(id).matches())  { st.skippedNoise++; continue; }
            if (CALENDAR_DATE_8D.matcher(id).matches()) { st.skippedNoise++; continue; }
            if (found.add(id)) {
                st.localMap.computeIfAbsent(vKey(id), k -> new StringBuilder()).append(",").append(locationEntry);
            }
        }
        return found;
    }

    /** Named/typed ID extraction only (used for continuation/body lines — no thread bracket to key off). */
    private void indexTypedIdsOnly(String text, String locationEntry, FileIndexState st, Set<String> alreadyWrittenValues) {
        for (ExtractedId extracted : idExtractor.extract(text)) {
            String value = extracted.idValue();
            if (alreadyWrittenValues.add(value)) {
                st.localMap.computeIfAbsent(vKey(value), k -> new StringBuilder()).append(",").append(locationEntry);
            }
            st.localMap.computeIfAbsent(tKey(extracted.idType(), value), k -> new StringBuilder()).append(",").append(locationEntry);
        }
    }

    /** Named/typed ID extraction + thread-history + free-text token indexing, for timestamp lines. */
    private void indexTypedThreadAndTokens(String line, String locationEntry, FileIndexState st, Set<String> alreadyWrittenValues) {
        LineHeader header = parseLineHeader(line);
        if (header == null) return;

        if (!header.thread().isEmpty()) {
            st.localMap.computeIfAbsent(thKey(header.thread()), k -> new StringBuilder()).append(",").append(locationEntry);
        }

        indexTypedIdsOnly(header.loggerAndMessage(), locationEntry, st, alreadyWrittenValues);

        for (String token : Tokenizer.tokenize(header.loggerAndMessage())) {
            st.localMap.computeIfAbsent(tokKey(token), k -> new StringBuilder()).append(",").append(locationEntry);
        }
    }

    private record LineHeader(String thread, String loggerAndMessage) {}

    /**
     * Bracket-based thread/message split, mirroring TraceReconstructor.parseLine:
     *   2026-05-19 21:00:03,286 INFO  [Default Executor-thread-12388] Logger: Msg
     */
    private static LineHeader parseLineHeader(String line) {
        if (line.length() < 25) return null;
        int bracketOpen = line.indexOf('[', 23);
        if (bracketOpen < 0) return null;
        int bracketClose = line.indexOf(']', bracketOpen + 1);
        if (bracketClose < 0) return null;
        String thread = line.substring(bracketOpen + 1, bracketClose);
        String rest = (bracketClose + 2 < line.length()) ? line.substring(bracketClose + 2) : "";
        return new LineHeader(thread, rest);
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
        durableWriteOptions.close();
        db.close();
        dbOptions.close();
    }
}
