package com.logflow.analyzer;

import java.time.LocalDateTime;

/**
 * Immutable representation of a log event.
 * Implements Comparable to allow for easy chronological sorting.
 */
public record LogEvent(
    LocalDateTime timestamp,
    String thread,
    String level,
    String logger,
    String message,
    String fileName,
    long offset,
    Reason reason,
    String sessionId
) implements Comparable<LogEvent> {

    /** Why this event is present in a search result (nullable — set once classified). */
    public enum Reason { SEED, LIFECYCLE, RELATED_EXPANSION, ASYNC_BRIDGE }

    public LogEvent withReason(Reason newReason) {
        return new LogEvent(timestamp, thread, level, logger, message, fileName, offset, newReason, sessionId);
    }

    public LogEvent withSessionId(String newSessionId) {
        return new LogEvent(timestamp, thread, level, logger, message, fileName, offset, reason, newSessionId);
    }

    @Override
    public int compareTo(LogEvent other) {
        return this.timestamp.compareTo(other.timestamp);
    }
}
