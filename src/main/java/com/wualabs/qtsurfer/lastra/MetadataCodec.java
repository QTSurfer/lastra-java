package com.wualabs.qtsurfer.lastra;

import java.nio.charset.CharsetEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Encodes and decodes the per-column metadata map (see FORMAT.md, "Metadata").
 *
 * <p>The wire form is a flat JSON object of string keys and string values, written without
 * escapes. The three reference readers (Java, Python, TypeScript) do not parse it alike, so the
 * writer side is strict and stays inside the subset all of them read the same way, and the reader
 * side is lenient and never rejects a file because of its metadata.
 */
final class MetadataCodec {

    private MetadataCodec() {}

    /**
     * Validates {@code metadata} and encodes it, in the iteration order of the map.
     *
     * @throws IllegalArgumentException if a key or value is outside the allowed subset or the
     *     encoded object is longer than {@link Lastra#MAX_METADATA_BYTES} bytes
     */
    static byte[] encode(String column, Map<String, String> metadata) {
        StringBuilder sb = new StringBuilder("{");
        boolean first = true;
        for (Map.Entry<String, String> e : metadata.entrySet()) {
            String key = e.getKey();
            String value = e.getValue();
            checkKey(column, key);
            checkValue(column, key, value);
            if (!first) sb.append(',');
            sb.append('"').append(key).append("\":\"").append(value).append('"');
            first = false;
        }
        byte[] bytes = sb.append('}').toString().getBytes(StandardCharsets.UTF_8);
        if (bytes.length > Lastra.MAX_METADATA_BYTES) {
            throw new IllegalArgumentException(
                    "Metadata of column '" + column + "' encodes to " + bytes.length
                            + " bytes; the limit is " + Lastra.MAX_METADATA_BYTES);
        }
        return bytes;
    }

    /**
     * Decodes a metadata blob. Never throws: a pair that cannot be parsed is skipped and a blob
     * that is not an object reads as an empty map.
     */
    static Map<String, String> decode(String json) {
        String s = json.trim();
        if (!s.startsWith("{") || !s.endsWith("}")) return Collections.emptyMap();
        s = s.substring(1, s.length() - 1);
        if (s.trim().isEmpty()) return Collections.emptyMap();
        Map<String, String> map = new LinkedHashMap<>();
        for (String pair : s.split(",")) {
            int colon = pair.indexOf(':');
            if (colon < 0) continue;
            String key = pair.substring(0, colon).trim().replace("\"", "");
            String value = pair.substring(colon + 1).trim().replace("\"", "");
            if (key.isEmpty()) continue;
            map.put(key, value);
        }
        return map;
    }

    private static void checkKey(String column, String key) {
        if (key == null || key.isEmpty()) {
            throw new IllegalArgumentException(
                    "Metadata of column '" + column + "' has an empty or null key");
        }
        for (int i = 0; i < key.length(); i++) {
            char c = key.charAt(i);
            if (c == '"' || c == ',' || c == ':' || c == '\\' || c < 0x20) {
                throw new IllegalArgumentException(
                        "Metadata key '" + printable(key) + "' of column '" + column
                                + "' contains a character that is not allowed (" + describe(c)
                                + "); keys cannot contain \" , : \\ or control characters");
            }
        }
        requireUtf8(column, key);
    }

    private static void checkValue(String column, String key, String value) {
        if (value == null) {
            throw new IllegalArgumentException(
                    "Metadata value of key '" + key + "' of column '" + column + "' is null");
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == '"' || c == ',' || c == '\\' || c < 0x20) {
                throw new IllegalArgumentException(
                        "Metadata value of key '" + key + "' of column '" + column
                                + "' contains a character that is not allowed (" + describe(c)
                                + "); values cannot contain \" , \\ or control characters");
            }
        }
        requireUtf8(column, value);
    }

    private static void requireUtf8(String column, String text) {
        CharsetEncoder encoder = StandardCharsets.UTF_8.newEncoder();
        if (!encoder.canEncode(text)) {
            throw new IllegalArgumentException(
                    "Metadata of column '" + column + "' has text that is not valid UTF-8 "
                            + "(an unpaired surrogate)");
        }
    }

    private static String describe(char c) {
        return c < 0x20 || c == '"' || c == '\\'
                ? String.format("U+%04X", (int) c)
                : "'" + c + "'";
    }

    private static String printable(String s) {
        return s.length() > 40 ? s.substring(0, 40) + "..." : s;
    }
}
