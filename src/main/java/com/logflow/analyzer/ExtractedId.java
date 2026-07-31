package com.logflow.analyzer;

/**
 * One named/typed ID found in a line of log text.
 *
 * @param idType     the configured name, e.g. "caseNo", "processId"
 * @param idValue    the extracted value
 * @param expandable whether this type should participate in related-ID chain expansion
 */
public record ExtractedId(String idType, String idValue, boolean expandable) {
}
