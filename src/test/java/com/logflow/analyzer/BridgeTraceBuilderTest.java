package com.logflow.analyzer;

import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class BridgeTraceBuilderTest {

    private static final String CONFIG_JSON =
        "{"
        + "\"caseNo\": {\"expand\": true, \"patterns\": [\"caseNo=(\\\\d+)\"]},"
        + "\"other\": {\"expand\": false, \"patterns\": [\"other=(\\\\d+)\"]}"
        + "}";

    private final IdExtractor extractor = new IdExtractor(IdPatternConfig.parse(CONFIG_JSON));

    private static final LocalDateTime BASE = LocalDateTime.of(2026, 5, 13, 10, 0, 0);

    private static LogEvent eventAt(LocalDateTime ts, String message) {
        return new LogEvent(ts, "thread-x", "INFO", "Logger", message, "f.log", 0, null, null);
    }

    @Test
    void sharedExpandableTokenCreatesBridgeEdge() {
        Map<String, List<LogEvent>> sessions = new LinkedHashMap<>();
        sessions.put("sessionA", List.of(eventAt(BASE, "Request caseNo=123 started")));
        sessions.put("sessionB", List.of(eventAt(BASE.plusSeconds(5), "Async worker picked up caseNo=123")));

        BridgeTraceBuilder.Result result = BridgeTraceBuilder.build(sessions, Set.of("sessionA"), extractor);

        assertEquals(1, result.edges().size());
        BridgeTraceBuilder.Edge edge = result.edges().get(0);
        assertEquals("sessionA", edge.fromSessionId());
        assertEquals("sessionB", edge.toSessionId());
        assertEquals("caseNo", edge.idType());
        assertEquals("123", edge.idValue());
        assertEquals(List.of("sessionA", "sessionB"), result.orderedSessionIds());
    }

    @Test
    void nonExpandableSharedTokenDoesNotCreateBridge() {
        Map<String, List<LogEvent>> sessions = new LinkedHashMap<>();
        sessions.put("sessionA", List.of(eventAt(BASE, "Request other=999 started")));
        sessions.put("sessionB", List.of(eventAt(BASE.plusSeconds(5), "Unrelated other=999 mention")));

        BridgeTraceBuilder.Result result = BridgeTraceBuilder.build(sessions, Set.of("sessionA"), extractor);

        assertTrue(result.edges().isEmpty());
    }

    @Test
    void unreachableSessionsAppendedAtEndSortedByTimestamp() {
        Map<String, List<LogEvent>> sessions = new LinkedHashMap<>();
        sessions.put("sessionA", List.of(eventAt(BASE, "Request caseNo=1 started")));
        sessions.put("sessionB", List.of(eventAt(BASE.plusSeconds(5), "Async caseNo=1 continues")));
        sessions.put("sessionZ", List.of(eventAt(BASE.minusMinutes(1), "Totally unrelated batch job log line")));

        BridgeTraceBuilder.Result result = BridgeTraceBuilder.build(sessions, Set.of("sessionA"), extractor);

        assertEquals(List.of("sessionA", "sessionB", "sessionZ"), result.orderedSessionIds());
    }

    @Test
    void multipleSeedsOrderedByFirstTimestamp() {
        Map<String, List<LogEvent>> sessions = new LinkedHashMap<>();
        sessions.put("late", List.of(eventAt(BASE.plusMinutes(1), "no tokens here")));
        sessions.put("early", List.of(eventAt(BASE, "no tokens here either")));

        BridgeTraceBuilder.Result result = BridgeTraceBuilder.build(sessions, Set.of("late", "early"), extractor);

        assertEquals(List.of("early", "late"), result.orderedSessionIds());
    }

    @Test
    void seedSessionIdsPreservedInResult() {
        Map<String, List<LogEvent>> sessions = new LinkedHashMap<>();
        sessions.put("sessionA", List.of(eventAt(BASE, "caseNo=1")));

        BridgeTraceBuilder.Result result = BridgeTraceBuilder.build(sessions, Set.of("sessionA"), extractor);

        assertTrue(result.seedSessionIds().contains("sessionA"));
    }
}
