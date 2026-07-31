package com.logflow.analyzer;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Shared index-time / query-time tokenizer backing the free-text keyword search
 * index. A single, deterministic implementation used on both sides guarantees a
 * query and the indexed postings it needs to match are tokenized identically.
 *
 * Lowercase; splits on any run of characters other than letters/digits/_/./-;
 * drops tokens shorter than {@link #MIN_TOKEN_LENGTH} (too short to be a useful
 * search term and would otherwise bloat postings lists for near-zero query value).
 */
public final class Tokenizer {
    private static final int MIN_TOKEN_LENGTH = 3;

    private Tokenizer() {}

    public static List<String> tokenize(String text) {
        if (text == null || text.isEmpty()) return List.of();

        Set<String> tokens = new LinkedHashSet<>();
        int len = text.length();
        int start = -1;

        for (int i = 0; i <= len; i++) {
            char c = (i < len) ? text.charAt(i) : ' ';
            boolean isWordChar = Character.isLetterOrDigit(c) || c == '_' || c == '.' || c == '/' || c == '-';
            if (isWordChar) {
                if (start < 0) start = i;
                continue;
            }
            if (start >= 0) {
                String token = text.substring(start, i);
                start = -1;
                if (token.length() >= MIN_TOKEN_LENGTH) {
                    tokens.add(token.toLowerCase());
                }
            }
        }
        return new ArrayList<>(tokens);
    }
}
