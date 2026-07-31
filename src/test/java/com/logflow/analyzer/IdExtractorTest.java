package com.logflow.analyzer;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class IdExtractorTest {

    private static IdExtractor extractorFor(String json) {
        return new IdExtractor(IdPatternConfig.parse(json));
    }

    @Test
    void extractsNamedTypeFromMatchingText() {
        String config = "{ \"caseNo\": { \"expand\": true, \"patterns\": [\"caseNo=(\\\\d+)\"] } }";
        IdExtractor extractor = extractorFor(config);

        List<ExtractedId> results = extractor.extract("Processing request caseNo=0056363 now");

        assertEquals(1, results.size());
        assertEquals("caseNo", results.get(0).idType());
        assertEquals("0056363", results.get(0).idValue());
        assertTrue(results.get(0).expandable());
    }

    @Test
    void expandFlagPropagatesFromConfig() {
        String config = "{ \"a\": { \"expand\": true, \"patterns\": [\"a=(\\\\d+)\"] }, "
            + "\"b\": { \"expand\": false, \"patterns\": [\"b=(\\\\d+)\"] } }";
        IdExtractor extractor = extractorFor(config);

        List<ExtractedId> results = extractor.extract("a=1 b=2");

        assertEquals(2, results.size());
        assertTrue(results.stream().filter(r -> r.idType().equals("a")).findFirst().orElseThrow().expandable());
        assertFalse(results.stream().filter(r -> r.idType().equals("b")).findFirst().orElseThrow().expandable());
    }

    @Test
    void disabledTypeIsNeverExtracted() {
        String config = "{ \"caseNo\": { \"enabled\": false, \"patterns\": [\"caseNo=(\\\\d+)\"] } }";
        IdExtractor extractor = extractorFor(config);

        assertTrue(extractor.extract("caseNo=0056363").isEmpty());
    }

    @Test
    void minMaxDigitValidationAppliesGenericallyNotJustToCaseNo() {
        // The Python reference hardcodes digit-length validation to "caseNo" only;
        // this Java port generalizes it to any type that declares min/max digits.
        String config = "{ \"myId\": { \"min_digits\": 5, \"max_digits\": 5, \"patterns\": [\"myId=(\\\\d+)\"] } }";
        IdExtractor extractor = extractorFor(config);

        assertEquals(1, extractor.extract("myId=12345").size(), "5 digits must pass");
        assertTrue(extractor.extract("myId=1234").isEmpty(), "4 digits must be rejected (too short)");
        assertTrue(extractor.extract("myId=123456").isEmpty(), "6 digits must be rejected (too long)");
    }

    @Test
    void globalIgnorePatternSkipsEntireLine() {
        String config = "{ \"GLOBAL_IGNORE_PATTERNS\": [\"noisy-report\"], "
            + "\"caseNo\": { \"patterns\": [\"caseNo=(\\\\d+)\"] } }";
        IdExtractor extractor = extractorFor(config);

        assertTrue(extractor.extract("noisy-report dump caseNo=0056363").isEmpty());
        assertEquals(1, extractor.extract("caseNo=0056363").size());
    }

    @Test
    void dynamicKeyModeUsesFirstGroupAsTypeName() {
        String config = "{ \"generic\": { \"dynamic_key\": true, \"expand\": false, "
            + "\"patterns\": [\"([A-Za-z]+)=(\\\\d+)\"] } }";
        IdExtractor extractor = extractorFor(config);

        List<ExtractedId> results = extractor.extract("processId=42");

        assertEquals(1, results.size());
        assertEquals("processId", results.get(0).idType());
        assertEquals("42", results.get(0).idValue());
    }

    @Test
    void duplicateValuesWithinOneLineAreDeduplicated() {
        String config = "{ \"caseNo\": { \"patterns\": [\"caseNo=(\\\\d+)\"] } }";
        IdExtractor extractor = extractorFor(config);

        List<ExtractedId> results = extractor.extract("caseNo=1 ... caseNo=1 again");

        assertEquals(1, results.size());
    }

    @Test
    void emptyOrNullTextReturnsEmptyList() {
        IdExtractor extractor = extractorFor("{ \"caseNo\": { \"patterns\": [\"caseNo=(\\\\d+)\"] } }");

        assertTrue(extractor.extract("").isEmpty());
        assertTrue(extractor.extract(null).isEmpty());
    }

    @Test
    void emptyConfigExtractsNothing() {
        IdExtractor extractor = new IdExtractor(IdPatternConfig.empty());

        assertTrue(extractor.extract("caseNo=0056363, any text at all").isEmpty());
    }

    @Test
    void characterClassInPatternDoesNotBreakHintPreFilter() {
        // Regression test: the pre-filter hint used to be computed by treating
        // character-class content (e.g. "0-9A-Za-z-") as a required literal run,
        // which meant a pattern like this (mirroring the real applicationNo
        // pattern) would almost never pre-filter-match real text and silently
        // stop extracting anything.
        String config = "{ \"applicationNo\": { \"expand\": true, "
            + "\"patterns\": [\"\\\"applicationNo\\\"\\\\s*:\\\\s*\\\"([0-9A-Za-z-]{10,30})\\\"\"] } }";
        IdExtractor extractor = extractorFor(config);

        List<ExtractedId> results = extractor.extract("\"applicationNo\":\"008202662C4000001305\"");

        assertEquals(1, results.size());
        assertEquals("applicationNo", results.get(0).idType());
        assertEquals("008202662C4000001305", results.get(0).idValue());
    }
}
