package com.logflow.analyzer;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class SourceFileManifestTest {

    private SourceFileManifest.PlanEntry find(List<SourceFileManifest.PlanEntry> plan, String name) {
        return plan.stream().filter(e -> e.fileName().equals(name)).findFirst()
            .orElseThrow(() -> new AssertionError("No plan entry for " + name));
    }

    @Test
    void newFileNotInPreviousManifest() {
        Map<String, SourceFileManifest.FileRecord> previous = Map.of();
        Map<String, SourceFileManifest.FileRecord> current = Map.of(
            "a.log", new SourceFileManifest.FileRecord(100, 1000)
        );

        List<SourceFileManifest.PlanEntry> plan = SourceFileManifest.classify(previous, current);

        assertEquals(1, plan.size());
        assertEquals(SourceFileManifest.Status.NEW, plan.get(0).status());
    }

    @Test
    void unchangedFileSameSizeAndMtime() {
        Map<String, SourceFileManifest.FileRecord> previous = Map.of(
            "a.log", new SourceFileManifest.FileRecord(100, 1000)
        );
        Map<String, SourceFileManifest.FileRecord> current = Map.of(
            "a.log", new SourceFileManifest.FileRecord(100, 1000)
        );

        List<SourceFileManifest.PlanEntry> plan = SourceFileManifest.classify(previous, current);

        assertEquals(SourceFileManifest.Status.UNCHANGED, find(plan, "a.log").status());
    }

    @Test
    void grownFileHasLargerSize() {
        Map<String, SourceFileManifest.FileRecord> previous = Map.of(
            "a.log", new SourceFileManifest.FileRecord(100, 1000)
        );
        Map<String, SourceFileManifest.FileRecord> current = Map.of(
            "a.log", new SourceFileManifest.FileRecord(250, 2000)
        );

        List<SourceFileManifest.PlanEntry> plan = SourceFileManifest.classify(previous, current);

        SourceFileManifest.PlanEntry entry = find(plan, "a.log");
        assertEquals(SourceFileManifest.Status.GROWN, entry.status());
        assertEquals(100, entry.previous().size(), "GROWN entry must retain the previous size for delta indexing");
    }

    @Test
    void shrunkFileIsChangedAnomalous() {
        Map<String, SourceFileManifest.FileRecord> previous = Map.of(
            "a.log", new SourceFileManifest.FileRecord(500, 5000)
        );
        Map<String, SourceFileManifest.FileRecord> current = Map.of(
            "a.log", new SourceFileManifest.FileRecord(100, 6000)
        );

        List<SourceFileManifest.PlanEntry> plan = SourceFileManifest.classify(previous, current);

        assertEquals(SourceFileManifest.Status.CHANGED_ANOMALOUS, find(plan, "a.log").status());
    }

    @Test
    void sameSizeDifferentMtimeIsChangedAnomalous() {
        Map<String, SourceFileManifest.FileRecord> previous = Map.of(
            "a.log", new SourceFileManifest.FileRecord(500, 5000)
        );
        Map<String, SourceFileManifest.FileRecord> current = Map.of(
            "a.log", new SourceFileManifest.FileRecord(500, 9999)
        );

        List<SourceFileManifest.PlanEntry> plan = SourceFileManifest.classify(previous, current);

        assertEquals(SourceFileManifest.Status.CHANGED_ANOMALOUS, find(plan, "a.log").status());
    }

    @Test
    void missingFromCurrentIsDeleted() {
        Map<String, SourceFileManifest.FileRecord> previous = Map.of(
            "a.log", new SourceFileManifest.FileRecord(100, 1000),
            "b.log", new SourceFileManifest.FileRecord(200, 2000)
        );
        Map<String, SourceFileManifest.FileRecord> current = Map.of(
            "a.log", new SourceFileManifest.FileRecord(100, 1000)
        );

        List<SourceFileManifest.PlanEntry> plan = SourceFileManifest.classify(previous, current);

        assertEquals(2, plan.size());
        assertEquals(SourceFileManifest.Status.UNCHANGED, find(plan, "a.log").status());
        assertEquals(SourceFileManifest.Status.DELETED, find(plan, "b.log").status());
        assertNull(find(plan, "b.log").current());
    }

    @Test
    void emptyInputsProduceEmptyPlan() {
        assertTrue(SourceFileManifest.classify(Map.of(), Map.of()).isEmpty());
    }
}
