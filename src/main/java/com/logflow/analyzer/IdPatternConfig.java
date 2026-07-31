package com.logflow.analyzer;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Loads the named/typed ID extraction config (id-patterns.json): per-type regexes,
 * an "expand" flag (participate in related-ID chain expansion), optional digit-length
 * validation, a "dynamic_key" mode (group(1) = type name, group(2) = value), an
 * enabled/disabled flag, and file-wide GLOBAL_IGNORE_PATTERNS lines to skip entirely.
 *
 * Mirrors loananalyzer/core/id_extractors.py + config/id_patterns.json (same target
 * application, same log text — patterns port over directly).
 */
public final class IdPatternConfig {

    public record IdTypeSpec(
        String idType,
        List<Pattern> compiled,
        List<String> hints, // same size/order as compiled; null entry = no safe hint, always run that pattern
        boolean expand,
        boolean dynamicKey,
        Integer minDigits,
        Integer maxDigits
    ) {}

    /**
     * Computes a cheap, safe pre-filter hint for a regex pattern: the longest
     * contiguous literal (non-metacharacter) substring in it, lowercased. Any
     * match of the compiled pattern MUST contain this substring, so callers can
     * skip the (much more expensive) regex entirely when a fast
     * {@code lowercaseText.contains(hint)} check fails first.
     *
     * Returns null (meaning "always run the regex, no safe hint") when the
     * pattern contains top-level alternation ("|") — a match could come from
     * ANY branch, so requiring one branch's literal text would incorrectly
     * reject matches from other branches — or when no literal run of useful
     * length (&gt;= 4 chars) exists.
     */
    static String computeHint(String patternSource) {
        if (patternSource.indexOf('|') >= 0) return null;

        StringBuilder current = new StringBuilder();
        String longest = "";
        boolean inClass = false; // inside an unescaped [...] character class
        int i = 0;
        while (i < patternSource.length()) {
            char c = patternSource.charAt(i);

            if (c == '\\' && i + 1 < patternSource.length()) {
                char next = patternSource.charAt(i + 1);
                if (inClass) {
                    // Escaped char inside a class is still class content, not literal — skip it.
                    i += 2;
                    continue;
                }
                if ("dDwWsSbB".indexOf(next) >= 0) {
                    // \d \D \w \W \s \S \b \B are variable/zero-width — not literal, breaks the run
                    if (current.length() > longest.length()) longest = current.toString();
                    current.setLength(0);
                } else {
                    // Escaped literal character, e.g. \" \\ \. \( \)
                    current.append(next);
                }
                i += 2;
                continue;
            }

            if (inClass) {
                // Character classes ([A-Za-z], [0-9-], [^,\s)] ...) match ONE OF several
                // alternatives, exactly like top-level "|" — their content must never be
                // treated as a required literal run (that would silently break patterns
                // like "([0-9A-Za-z-]{10,30})" by requiring literal text "0-9a-za-z-").
                if (c == ']') inClass = false;
                i++;
                continue;
            }
            if (c == '[') {
                inClass = true;
                if (current.length() > longest.length()) longest = current.toString();
                current.setLength(0);
                i++;
                continue;
            }

            if ("()]{}?*+.^$".indexOf(c) >= 0) {
                if (current.length() > longest.length()) longest = current.toString();
                current.setLength(0);
                i++;
                continue;
            }
            current.append(c);
            i++;
        }
        if (current.length() > longest.length()) longest = current.toString();

        String result = longest.toLowerCase();
        return result.length() >= 4 ? result : null;
    }

    private final List<Pattern> globalIgnorePatterns;
    private final List<IdTypeSpec> enabledTypes;

    private IdPatternConfig(List<Pattern> globalIgnorePatterns, List<IdTypeSpec> enabledTypes) {
        this.globalIgnorePatterns = globalIgnorePatterns;
        this.enabledTypes = enabledTypes;
    }

    public List<Pattern> globalIgnorePatterns() { return globalIgnorePatterns; }
    public List<IdTypeSpec> enabledTypes() { return enabledTypes; }

    public static IdPatternConfig empty() {
        return new IdPatternConfig(List.of(), List.of());
    }

    /**
     * Load order: explicit path (if given and readable) -&gt; {@code <dbDir>/id-patterns.json}
     * (lets a user override patterns by dropping a file next to the persistent index
     * volume, without rebuilding the image) -&gt; bundled classpath default.
     */
    public static IdPatternConfig load(String explicitPath, String dbDir) throws IOException {
        return parse(readFirstAvailable(explicitPath, dbDir));
    }

    private static String readFirstAvailable(String explicitPath, String dbDir) throws IOException {
        if (explicitPath != null && !explicitPath.isBlank()) {
            Path p = Path.of(explicitPath);
            if (Files.isRegularFile(p)) return Files.readString(p, StandardCharsets.UTF_8);
            System.err.println("  [Warn] --id-config path not found: " + explicitPath + " (falling back)");
        }
        if (dbDir != null && !dbDir.isBlank()) {
            Path p = Path.of(dbDir, "id-patterns.json");
            if (Files.isRegularFile(p)) return Files.readString(p, StandardCharsets.UTF_8);
        }
        try (InputStream in = IdPatternConfig.class.getResourceAsStream("/id-patterns.json")) {
            if (in == null) throw new IOException("Bundled id-patterns.json resource is missing from the jar");
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    static IdPatternConfig parse(String json) {
        JsonObject root = JsonParser.parseString(json).getAsJsonObject();

        List<Pattern> ignore = new ArrayList<>();
        if (root.has("GLOBAL_IGNORE_PATTERNS")) {
            for (JsonElement el : root.getAsJsonArray("GLOBAL_IGNORE_PATTERNS")) {
                ignore.add(Pattern.compile(el.getAsString(), Pattern.CASE_INSENSITIVE));
            }
        }

        List<IdTypeSpec> types = new ArrayList<>();
        for (Map.Entry<String, JsonElement> entry : root.entrySet()) {
            String idType = entry.getKey();
            if (idType.equals("GLOBAL_IGNORE_PATTERNS")) continue;
            if (!entry.getValue().isJsonObject()) continue;
            JsonObject details = entry.getValue().getAsJsonObject();

            if (details.has("enabled") && !details.get("enabled").getAsBoolean()) continue;

            List<Pattern> compiled = new ArrayList<>();
            List<String> hints = new ArrayList<>();
            if (details.has("patterns")) {
                for (JsonElement el : details.getAsJsonArray("patterns")) {
                    String patternSource = el.getAsString();
                    compiled.add(Pattern.compile(patternSource, Pattern.CASE_INSENSITIVE));
                    hints.add(computeHint(patternSource));
                }
            }
            boolean expand = details.has("expand") && details.get("expand").getAsBoolean();
            boolean dynamicKey = details.has("dynamic_key") && details.get("dynamic_key").getAsBoolean();
            Integer minDigits = details.has("min_digits") && !details.get("min_digits").isJsonNull()
                ? details.get("min_digits").getAsInt() : null;
            Integer maxDigits = details.has("max_digits") && !details.get("max_digits").isJsonNull()
                ? details.get("max_digits").getAsInt() : null;

            types.add(new IdTypeSpec(idType, compiled, hints, expand, dynamicKey, minDigits, maxDigits));
        }

        return new IdPatternConfig(List.copyOf(ignore), List.copyOf(types));
    }
}
