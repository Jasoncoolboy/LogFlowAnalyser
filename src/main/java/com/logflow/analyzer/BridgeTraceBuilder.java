package com.logflow.analyzer;

import java.time.LocalDateTime;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Builds an explicit parent-to-child causal trace across sessions connected by
 * shared "expandable" ID tokens, mirroring loananalyzer/core/analyzer.py's
 * _write_sequence_file BFS. This is an annotation/reorganization pass over the
 * already-gathered timeline (same scope as the Python reference) — it never
 * expands what was searched, only how the result is explained: which session
 * caused which other session to be pulled in, and via what ID.
 */
public final class BridgeTraceBuilder {

    public record Edge(String fromSessionId, String toSessionId, String idType, String idValue) {}

    public record Result(List<String> orderedSessionIds, List<Edge> edges, Set<String> seedSessionIds) {}

    private record TokenKey(String idType, String idValue) {}

    private record NeighbourCandidate(String sessionId, TokenKey token, LocalDateTime firstTs) {}

    private BridgeTraceBuilder() {}

    /**
     * @param sessions       sessionId -> events in that session
     * @param seedSessionIds sessions containing the user's direct/seed hits — BFS starts here
     * @param extractor      re-scans each session's messages for expandable ID tokens
     */
    public static Result build(Map<String, List<LogEvent>> sessions, Set<String> seedSessionIds, IdExtractor extractor) {
        Map<String, Set<TokenKey>> sessionTokens = new LinkedHashMap<>();
        for (Map.Entry<String, List<LogEvent>> e : sessions.entrySet()) {
            Set<TokenKey> tokens = new LinkedHashSet<>();
            for (LogEvent event : e.getValue()) {
                for (ExtractedId id : extractor.extract(event.message())) {
                    if (id.expandable()) tokens.add(new TokenKey(id.idType(), id.idValue()));
                }
            }
            sessionTokens.put(e.getKey(), tokens);
        }

        // token -> sessions containing it; keep only tokens shared by >= 2 sessions ("bridges").
        Map<TokenKey, List<String>> tokenSessions = new LinkedHashMap<>();
        for (Map.Entry<String, Set<TokenKey>> e : sessionTokens.entrySet()) {
            for (TokenKey token : e.getValue()) {
                tokenSessions.computeIfAbsent(token, k -> new ArrayList<>()).add(e.getKey());
            }
        }
        Map<TokenKey, List<String>> bridgeTokens = new LinkedHashMap<>();
        for (Map.Entry<TokenKey, List<String>> e : tokenSessions.entrySet()) {
            if (e.getValue().size() >= 2) bridgeTokens.put(e.getKey(), e.getValue());
        }

        Map<String, LocalDateTime> firstTs = new HashMap<>();
        for (Map.Entry<String, List<LogEvent>> e : sessions.entrySet()) {
            LocalDateTime min = null;
            for (LogEvent ev : e.getValue()) {
                if (min == null || ev.timestamp().isBefore(min)) min = ev.timestamp();
            }
            firstTs.put(e.getKey(), min);
        }

        List<String> ordered = new ArrayList<>();
        List<Edge> edges = new ArrayList<>();
        Set<String> visited = new LinkedHashSet<>();
        Deque<String> queue = new ArrayDeque<>();

        List<String> seedsSorted = new ArrayList<>(seedSessionIds);
        seedsSorted.retainAll(sessions.keySet());
        seedsSorted.sort(Comparator.comparing(id -> Optional.ofNullable(firstTs.get(id)).orElse(LocalDateTime.MIN)));
        for (String s : seedsSorted) {
            if (visited.add(s)) queue.add(s);
        }

        while (!queue.isEmpty()) {
            String current = queue.poll();
            ordered.add(current);

            List<NeighbourCandidate> neighbours = new ArrayList<>();
            for (TokenKey token : sessionTokens.getOrDefault(current, Set.of())) {
                List<String> bridgeSessions = bridgeTokens.get(token);
                if (bridgeSessions == null) continue;
                for (String nb : bridgeSessions) {
                    if (!visited.contains(nb)) {
                        neighbours.add(new NeighbourCandidate(nb, token, firstTs.get(nb)));
                    }
                }
            }
            neighbours.sort(Comparator.comparing(n -> Optional.ofNullable(n.firstTs()).orElse(LocalDateTime.MIN)));

            for (NeighbourCandidate nb : neighbours) {
                if (visited.add(nb.sessionId())) {
                    edges.add(new Edge(current, nb.sessionId(), nb.token().idType(), nb.token().idValue()));
                    queue.add(nb.sessionId());
                }
            }
        }

        List<String> remaining = new ArrayList<>();
        for (String id : sessions.keySet()) {
            if (!visited.contains(id)) remaining.add(id);
        }
        remaining.sort(Comparator.comparing(id -> Optional.ofNullable(firstTs.get(id)).orElse(LocalDateTime.MIN)));
        ordered.addAll(remaining);

        return new Result(ordered, edges, seedSessionIds);
    }
}
