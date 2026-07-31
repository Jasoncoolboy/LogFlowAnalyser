package com.logflow.analyzer;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Splits one thread's chronologically-sorted full history into "sessions" by
 * time gap, mirroring loananalyzer/core/analyzer.py's session_gap_seconds
 * heuristic. Thread-pool names (e.g. "Default Executor-thread-127") are reused
 * across many unrelated requests over a whole day, so a thread's raw full
 * history is a jumble of unrelated lifecycles. TraceReconstructor uses this as
 * a fallback for threads/files where its marker-based (ResponseLogging)
 * boundary scan can't find a marker within its scan window.
 */
public final class ThreadLifecycle {

    public static final int SESSION_GAP_SECONDS = 60;

    private ThreadLifecycle() {}

    /**
     * Splits {@code sortedEvents} (must already be sorted ascending by
     * timestamp) into sessions: a new session starts whenever the gap to the
     * previous event strictly exceeds {@code gap}.
     */
    public static List<List<LogEvent>> splitIntoSessions(List<LogEvent> sortedEvents, Duration gap) {
        List<List<LogEvent>> sessions = new ArrayList<>();
        if (sortedEvents.isEmpty()) return sessions;

        List<LogEvent> current = new ArrayList<>();
        LocalDateTime previousTs = null;

        for (LogEvent event : sortedEvents) {
            if (previousTs != null && Duration.between(previousTs, event.timestamp()).compareTo(gap) > 0) {
                sessions.add(current);
                current = new ArrayList<>();
            }
            current.add(event);
            previousTs = event.timestamp();
        }
        if (!current.isEmpty()) sessions.add(current);
        return sessions;
    }

    /**
     * Returns the session(s) that contain at least one of the given hit
     * locations. Hits are identified as "fileName:offset" strings (matching
     * LogEvent.fileName()+":"+LogEvent.offset()) rather than timestamps, since
     * timestamps are only millisecond-precision and could collide under high
     * throughput.
     */
    public static List<List<LogEvent>> sessionsContaining(List<List<LogEvent>> sessions, Set<String> hitKeys) {
        List<List<LogEvent>> result = new ArrayList<>();
        for (List<LogEvent> session : sessions) {
            boolean contains = false;
            for (LogEvent e : session) {
                if (hitKeys.contains(e.fileName() + ":" + e.offset())) {
                    contains = true;
                    break;
                }
            }
            if (contains) result.add(session);
        }
        return result;
    }
}
