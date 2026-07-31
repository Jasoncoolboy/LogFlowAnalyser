package com.logflow.analyzer;

import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.*;

class LogEventTest {

    private LogEvent sample(LocalDateTime ts) {
        return new LogEvent(ts, "thread-1", "INFO", "SomeLogger", "hello world", "file.log", 42L, null, null);
    }

    @Test
    void withReasonReturnsCopyWithOnlyReasonChanged() {
        LogEvent original = sample(LocalDateTime.of(2026, 1, 1, 0, 0));
        LogEvent updated = original.withReason(LogEvent.Reason.SEED);

        assertEquals(LogEvent.Reason.SEED, updated.reason());
        assertNull(original.reason(), "original record must remain unchanged (immutability)");
        assertEquals(original.timestamp(), updated.timestamp());
        assertEquals(original.thread(), updated.thread());
        assertEquals(original.sessionId(), updated.sessionId());
    }

    @Test
    void withSessionIdReturnsCopyWithOnlySessionIdChanged() {
        LogEvent original = sample(LocalDateTime.of(2026, 1, 1, 0, 0)).withReason(LogEvent.Reason.LIFECYCLE);
        LogEvent updated = original.withSessionId("thread-1#session1");

        assertEquals("thread-1#session1", updated.sessionId());
        assertNull(original.sessionId());
        assertEquals(LogEvent.Reason.LIFECYCLE, updated.reason(), "reason must survive a sessionId-only update");
    }

    @Test
    void compareToOrdersByTimestampOnly() {
        LogEvent earlier = sample(LocalDateTime.of(2026, 1, 1, 10, 0));
        LogEvent later = sample(LocalDateTime.of(2026, 1, 1, 11, 0));

        assertTrue(earlier.compareTo(later) < 0);
        assertTrue(later.compareTo(earlier) > 0);
        assertEquals(0, earlier.compareTo(earlier));
    }
}
