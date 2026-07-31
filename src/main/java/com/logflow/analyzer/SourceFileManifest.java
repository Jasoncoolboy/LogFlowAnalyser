package com.logflow.analyzer;

import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.WriteOptions;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Tracks per-file (size, mtime) so repeated indexing runs only touch new or
 * changed files instead of rebuilding everything from scratch every time.
 * Mirrors loananalyzer/core/indexer.py's incremental-indexing plan.
 *
 * {@link #classify} is a pure function over plain maps — no RocksDB — so it is
 * directly unit-testable. The remaining static methods are thin RocksDB-facing
 * helpers using the "MF" key namespace (see LogIndexer's namespace table).
 *
 * Real-world scoping: production logs here are hourly/sequence-rotated —
 * once a file is rotated out only the most-recently-modified file ever
 * actually grows. RocksDB has no cheap reverse index from "file -> its
 * postings keys", so rather than build expensive purge machinery for cases
 * that don't occur in this tool's real usage, CHANGED_ANOMALOUS/DELETED are
 * surfaced as an explicit warning recommending --reindex instead of being
 * silently (and expensively, or incorrectly) auto-corrected.
 */
public final class SourceFileManifest {

    public enum Status { NEW, UNCHANGED, GROWN, CHANGED_ANOMALOUS, DELETED }

    public record FileRecord(long size, long mtimeMillis) {}

    public record PlanEntry(String fileName, Status status, FileRecord previous, FileRecord current) {}

    private static final String NS = "MF";

    // Namespace/field separator byte, built from a plain hex literal (not a char
    // literal or escape sequence) so no control byte or escaping ambiguity can
    // ever land in this source file. Value is ASCII Unit Separator (0x1F), which
    // never appears in log-derived text or file names.
    private static final char SEP = (char) 0x1F;

    private SourceFileManifest() {}

    /**
     * Classifies every file in current against previous, and additionally emits
     * a DELETED entry for every file present in previous but absent from current.
     */
    public static List<PlanEntry> classify(Map<String, FileRecord> previous, Map<String, FileRecord> current) {
        List<PlanEntry> plan = new ArrayList<>();

        for (Map.Entry<String, FileRecord> e : current.entrySet()) {
            String name = e.getKey();
            FileRecord cur = e.getValue();
            FileRecord prev = previous.get(name);

            Status status;
            if (prev == null) {
                status = Status.NEW;
            } else if (prev.size() == cur.size() && prev.mtimeMillis() == cur.mtimeMillis()) {
                status = Status.UNCHANGED;
            } else if (cur.size() > prev.size()) {
                status = Status.GROWN;
            } else {
                status = Status.CHANGED_ANOMALOUS;
            }
            plan.add(new PlanEntry(name, status, prev, cur));
        }

        for (Map.Entry<String, FileRecord> e : previous.entrySet()) {
            if (!current.containsKey(e.getKey())) {
                plan.add(new PlanEntry(e.getKey(), Status.DELETED, e.getValue(), null));
            }
        }

        return plan;
    }

    private static byte[] key(String fileName) {
        return (NS + SEP + fileName).getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] encodeValue(FileRecord rec) {
        String s = rec.size() + String.valueOf(SEP) + rec.mtimeMillis();
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static FileRecord decodeValue(byte[] value) {
        String s = new String(value, StandardCharsets.UTF_8);
        int idx = s.indexOf(SEP);
        long size = Long.parseLong(s.substring(0, idx));
        long mtime = Long.parseLong(s.substring(idx + 1));
        return new FileRecord(size, mtime);
    }

    /** Loads every currently-recorded (fileName to FileRecord) manifest entry via a prefix scan. */
    public static Map<String, FileRecord> loadAll(RocksDB db) {
        Map<String, FileRecord> result = new LinkedHashMap<>();
        byte[] prefix = (NS + SEP).getBytes(StandardCharsets.UTF_8);
        try (RocksIterator it = db.newIterator()) {
            for (it.seek(prefix); it.isValid(); it.next()) {
                byte[] k = it.key();
                if (!startsWith(k, prefix)) break;
                String fileName = new String(k, prefix.length, k.length - prefix.length, StandardCharsets.UTF_8);
                result.put(fileName, decodeValue(it.value()));
            }
        }
        return result;
    }

    public static void put(RocksDB db, WriteOptions wo, String fileName, FileRecord rec) throws RocksDBException {
        db.put(wo, key(fileName), encodeValue(rec));
    }

    public static void remove(RocksDB db, WriteOptions wo, String fileName) throws RocksDBException {
        db.delete(wo, key(fileName));
    }

    private static boolean startsWith(byte[] arr, byte[] prefix) {
        if (arr.length < prefix.length) return false;
        for (int i = 0; i < prefix.length; i++) {
            if (arr[i] != prefix[i]) return false;
        }
        return true;
    }
}
