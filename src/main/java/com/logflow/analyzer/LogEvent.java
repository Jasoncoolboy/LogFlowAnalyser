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
    long offset
) implements Comparable<LogEvent> {
    @Override
    public int compareTo(LogEvent other) {
        return this.timestamp.compareTo(other.timestamp);
    }
}
