package com.logflow.analyzer;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Extracts named, typed IDs from a line of log text using a configured
 * {@link IdPatternConfig}. Mirrors loananalyzer/core/id_extractors.py's
 * {@code IDExtractor.extract}.
 *
 * Stateless over its (immutable, pre-compiled) config, so a single instance is
 * safely shared across virtual threads during indexing and reused for
 * related-ID expansion during search — {@link Matcher} instances are created
 * fresh per call/pattern, never shared.
 */
public final class IdExtractor {
    private final IdPatternConfig config;

    public IdExtractor(IdPatternConfig config) {
        this.config = config;
    }

    /**
     * Returns unique (idType, idValue) extractions in encounter order.
     * Returns an empty list immediately if the text matches any global-ignore pattern.
     */
    public List<ExtractedId> extract(String text) {
        if (text == null || text.isEmpty()) return List.of();

        for (Pattern ignore : config.globalIgnorePatterns()) {
            if (ignore.matcher(text).find()) return List.of();
        }

        // Computed once and reused as a cheap pre-filter for every pattern below --
        // avoids running the (much more expensive) regex engine on patterns whose
        // required literal substring isn't even present in this line.
        String lowerText = text.toLowerCase();

        Set<String> seen = new LinkedHashSet<>(); // dedup key: idType + ' ' + idValue
        List<ExtractedId> results = new ArrayList<>();

        for (IdPatternConfig.IdTypeSpec spec : config.enabledTypes()) {
            List<Pattern> patterns = spec.compiled();
            List<String> hints = spec.hints();
            for (int pi = 0; pi < patterns.size(); pi++) {
                String hint = hints.get(pi);
                if (hint != null && !lowerText.contains(hint)) continue;

                Pattern pattern = patterns.get(pi);
                Matcher m = pattern.matcher(text);
                while (m.find()) {
                    String idType = spec.idType();
                    String value;

                    if (spec.dynamicKey() && m.groupCount() >= 2) {
                        String keyVal = safeGroup(m, 1);
                        String valVal = safeGroup(m, 2);
                        if (keyVal != null && !keyVal.isBlank() && valVal != null && !valVal.isBlank()) {
                            idType = keyVal.trim();
                            value = valVal;
                        } else {
                            value = (valVal != null) ? valVal : m.group(0);
                        }
                    } else {
                        String g1 = safeGroup(m, 1);
                        value = (g1 != null) ? g1 : m.group(0);
                    }

                    if (value == null) continue;
                    value = value.trim();
                    if (value.isEmpty()) continue;
                    if (!validDigitLength(value, spec)) continue;

                    String dedupKey = idType + ' ' + value;
                    if (!seen.add(dedupKey)) continue;
                    results.add(new ExtractedId(idType, value, spec.expand()));
                }
            }
        }
        return results;
    }

    private static String safeGroup(Matcher m, int idx) {
        if (idx > m.groupCount()) return null;
        try {
            return m.group(idx);
        } catch (IllegalStateException e) {
            return null;
        }
    }

    /**
     * Generic digit-length validation, applied to ANY id_type that defines
     * min/max digits (the Python reference hardcodes this to "caseNo" only —
     * generalized here since the config already carries per-type bounds).
     */
    private static boolean validDigitLength(String value, IdPatternConfig.IdTypeSpec spec) {
        Integer min = spec.minDigits();
        Integer max = spec.maxDigits();
        if (min == null && max == null) return true;
        if (!isAllDigits(value)) return false;
        int len = value.length();
        if (min != null && len < min) return false;
        if (max != null && len > max) return false;
        return true;
    }

    private static boolean isAllDigits(String s) {
        if (s.isEmpty()) return false;
        for (int i = 0; i < s.length(); i++) {
            if (!Character.isDigit(s.charAt(i))) return false;
        }
        return true;
    }
}
