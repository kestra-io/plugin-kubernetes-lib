package io.kestra.plugin.kubernetes.shared.services;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.regex.Pattern;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.json.JsonWriteFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectWriter;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.kestra.core.serializers.JacksonMapper;

/**
 * Rewrites a {@code ::{...}::} line that a previous attempt already processed: log content is removed so it is not
 * logged twice, and assets are set apart so they are not published twice. Everything else (outputs, metrics, ...) is
 * kept. Works on the JSON tree so keys unknown to the compiled-against core survive. The line may carry secrets, so it is never logged.
 */
final class ReplayedLogLine {
    // Same syntax as core's TaskLogLineMatcher, which does not expose it.
    private static final Pattern FRAME = Pattern.compile("^::(\\{.*})::$");
    private static final ObjectMapper MAPPER = JacksonMapper.ofJson(false);
    // A raw U+2028, U+2029 or U+0085 is a line terminator for core's pattern: the line would no longer match and would be logged, secrets included.
    private static final ObjectWriter WRITER = MAPPER.writer().with(JsonWriteFeature.ESCAPE_NON_ASCII);

    private ReplayedLogLine() {
    }

    /**
     * @param line the line to pass on, empty when nothing but log content and assets was in it
     * @param assets the {@code assets} values removed from the line
     */
    record Replay(Optional<String> line, List<JsonNode> assets) {
    }

    /** Empty when the message is plain text, is not valid JSON, or carries nothing but log content. */
    static Optional<Replay> filter(String message) {
        var assets = new ArrayList<JsonNode>();
        var line = filter(message, assets);
        return line.isEmpty() && assets.isEmpty() ? Optional.empty() : Optional.of(new Replay(line, assets));
    }

    private static Optional<String> filter(String message, List<JsonNode> assets) {
        var matcher = FRAME.matcher(message);
        if (!matcher.find()) {
            return Optional.empty();
        }
        try {
            if (!(MAPPER.readTree(matcher.group(1)) instanceof ObjectNode frame)) {
                return Optional.empty();
            }
            frame.remove("logs");
            if (frame.remove("assets") instanceof ObjectNode removed) {
                assets.add(removed);
            }
            if (frame.get("otlp") instanceof ObjectNode otlp) {
                removeOtlpLogContent(otlp, assets);
                if (otlp.isEmpty()) {
                    frame.remove("otlp");
                }
            }
            return frame.isEmpty() ? Optional.empty() : Optional.of("::" + WRITER.writeValueAsString(frame) + "::");
        } catch (JsonProcessingException e) {
            return Optional.empty();
        }
    }

    private static void removeOtlpLogContent(ObjectNode otlp, List<JsonNode> assets) {
        prune(otlp, "resourceLogs", resourceLog ->
            prune(resourceLog, "scopeLogs", scopeLog ->
                prune(scopeLog, "logRecords", logRecord -> keepMarkerBody(logRecord, assets))));
    }

    /** Removes the rejected elements of the array, then the array itself once empty. Returns whether it remains. */
    private static boolean prune(JsonNode parent, String field, Predicate<JsonNode> keep) {
        if (!(parent instanceof ObjectNode object) || !object.has(field)) {
            return false;
        }
        var elements = object.get(field).elements();
        while (elements.hasNext()) {
            if (!keep.test(elements.next())) {
                elements.remove();
            }
        }
        if (object.get(field).isEmpty()) {
            object.remove(field);
            return false;
        }
        return true;
    }

    // With monitoring enabled, the lines the command printed arrive as record bodies, markers included.
    private static boolean keepMarkerBody(JsonNode logRecord, List<JsonNode> assets) {
        if (!(logRecord.get("body") instanceof ObjectNode body)) {
            return false;
        }
        var filtered = filter(body.path("stringValue").asText(), assets);
        filtered.ifPresent(line -> body.put("stringValue", line));
        return filtered.isPresent();
    }
}
