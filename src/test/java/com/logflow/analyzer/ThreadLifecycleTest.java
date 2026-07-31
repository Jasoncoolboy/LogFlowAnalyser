package com.logflow.analyzer;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class ThreadLifecycleTest {

    private static LogEvent eventAt(LocalDateTime ts, String file, long offset) {
        return new LogEvent(ts, "thread-1", "INFO", "Logger", "msg", file, offset, null, null);
    }

    private static final LocalDateTime BASE = LocalDateTime.of(2026, 5, 13, 10, 0, 0);
    private static final Duration GAP = Duration.ofSeconds(ThreadLifecycle.SESSION_GAP_SECONDS);

    @Test
    void emptyListProducesNoSessions() {
        assertTrue(ThreadLifecycle.splitIntoSessions(List.of(), GAP).isEmpty());
    }

    @Test
    void singleBurstStaysOneSession() {
        List<LogEvent> events = List.of(
            eventAt(BASE, "f.log", 0),
            eventAt(BASE.plusSeconds(1), "f.log", 10),
            eventAt(BASE.plusSeconds(30), "f.log", 20),
            eventAt(BASE.plusSeconds(59), "f.log", 30)
        );

        List<List<LogEvent>> sessions = ThreadLifecycle.splitIntoSessions(events, GAP);

        assertEquals(1, sessions.size());
        assertEquals(4, sessions.get(0).size());
    }

    @Test
    void gapExceedingThresholdSplitsIntoTwoSessions() {
        List<LogEvent> events = List.of(
            eventAt(BASE, "f.log", 0),
            eventAt(BASE.plusSeconds(10), "f.log", 10),
            // gap of 61s > 60s threshold -> new session
            eventAt(BASE.plusSeconds(71), "f.log", 20),
            eventAt(BASE.plusSeconds(75), "f.log", 30)
        );

        List<List<LogEvent>> sessions = ThreadLifecycle.splitIntoSessions(events, GAP);

        assertEquals(2, sessions.size());
        assertEquals(2, sessions.get(0).size());
        assertEquals(2, sessions.get(1).size());
    }

    @Test
    void gapExactlyAtThresholdDoesNotSplit() {
        List<LogEvent> events = List.of(
            eventAt(BASE, "f.log", 0),
            // exactly 60s -> "> gap" is false, must NOT split
            eventAt(BASE.plusSeconds(60), "f.log", 10)
        );

        List<List<LogEvent>> sessions = ThreadLifecycle.splitIntoSessions(events, GAP);

        assertEquals(1, sessions.size());
    }

    @Test
    void multipleGapsProduceMultipleSessions() {
        List<LogEvent> events = List.of(
            eventAt(BASE, "f.log", 0),
            eventAt(BASE.plusMinutes(10), "f.log", 10),
            eventAt(BASE.plusMinutes(20), "f.log", 20)
        );

        List<List<LogEvent>> sessions = ThreadLifecycle.splitIntoSessions(events, GAP);

        assertEquals(3, sessions.size());
    }

    @Test
    void sessionsContainingReturnsOnlyMatchingSessions() {
        List<LogEvent> session1 = List.of(eventAt(BASE, "f.log", 0), eventAt(BASE.plusSeconds(1), "f.log", 10));
        List<LogEvent> session2 = List.of(eventAt(BASE.plusMinutes(5), "f.log", 20));
        List<List<LogEvent>> sessions = List.of(session1, session2);

        List<List<LogEvent>> matched = ThreadLifecycle.sessionsContaining(sessions, Set.of("f.log:20"));

        assertEquals(1, matched.size());
        assertSame(session2, matched.get(0));
    }

    @Test
    void sessionsContainingReturnsEmptyWhenNoHitsMatch() {
        List<LogEvent> session1 = List.of(eventAt(BASE, "f.log", 0));
        List<List<LogEvent>> matched = ThreadLifecycle.sessionsContaining(List.of(session1), Set.of("other.log:999"));

        assertTrue(matched.isEmpty());
    }
}
