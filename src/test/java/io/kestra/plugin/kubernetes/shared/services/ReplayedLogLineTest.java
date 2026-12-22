package io.kestra.plugin.kubernetes.shared.services;

import java.util.List;
import java.util.regex.Pattern;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ReplayedLogLineTest {
    @Test
    void keepsEverythingButLogContent() {
        List.of(
            "::{\"outputs\":{\"key\":\"value\"}}::",
            "::{\"encryptedOutputs\":{\"key\":\"value\"}}::",
            "::{\"metrics\":[{\"name\":\"count\",\"type\":\"counter\",\"value\":1}]}::",
            "::{\"assets\":{\"outputs\":[{\"id\":\"table\",\"type\":\"TABLE\"}]}}::",
            "::{\"checkpoints\":{\"jobId\":\"42\"}}::",
            "::{\"otlp\":{\"resourceMetrics\":[{\"scopeMetrics\":[]}]}}::",
            "::{\"otlp\":{\"resourceSpans\":[{\"scopeSpans\":[]}]}}::"
        ).forEach(line -> assertThat(ReplayedLogLine.filter(line)).as(line).contains(line));
    }

    @Test
    void removesLogsFromAFrame() {
        assertThat(ReplayedLogLine.filter("::{\"outputs\":{\"a\":1},\"logs\":[{\"level\":\"INFO\",\"message\":\"hello\"}]}::"))
            .contains("::{\"outputs\":{\"a\":1}}::");
    }

    // As printed by Python's json.dumps. Raw, these characters are line terminators and core no longer matches the frame, so it logs it.
    @Test
    void keepsLineTerminatorsEscapedSoThatCoreStillMatchesTheFrame() {
        var core = Pattern.compile("^::(\\{.*})::$");
        List.of("\\u2028", "\\u2029", "\\u0085").forEach(escaped -> {
            var frame = "::{\"encryptedOutputs\":{\"token\":\"abc" + escaped + "def\"}}::";
            var nested = "::{\"otlp\":{\"resourceLogs\":[{\"scopeLogs\":[{\"logRecords\":[{\"body\":{\"stringValue\":\""
                + frame.replace("\\", "\\\\").replace("\"", "\\\"") + "\"}}]}]}]}}::";

            assertThat(ReplayedLogLine.filter(frame)).as(escaped).get().asString().matches(core).isEqualTo(frame);
            assertThat(ReplayedLogLine.filter(nested)).as(escaped).get().asString().matches(core).isEqualTo(nested);
        });
    }

    @Test
    void dropsALineWithNothingToRecover() {
        List.of(
            "plain text",
            "a ::{\"outputs\":{}}:: in the middle",
            "::not json::",
            "::{not json}::",
            "::{}::",
            "::{\"logs\":[{\"level\":\"INFO\",\"message\":\"hello\"}]}::",
            "::{\"otlp\":{\"resourceLogs\":[{\"scopeLogs\":[{\"logRecords\":[{\"body\":{\"stringValue\":\"hello\"}},{\"body\":{\"intValue\":\"1\"}},{}]}]}]}}::",
            "::{\"otlp\":{\"resourceLogs\":[{\"scopeLogs\":[{\"logRecords\":[{\"body\":{\"stringValue\":\"::{\\\"logs\\\":[{\\\"message\\\":\\\"hello\\\"}]}::\"}}]}]}]}}::"
        ).forEach(line -> assertThat(ReplayedLogLine.filter(line)).as(line).isEmpty());
    }

    @Test
    void keepsOnlyTheOtlpRecordsWhoseBodyIsItselfAFrameFilteredTheSameWay() {
        var line = "::{\"otlp\":{\"resourceLogs\":[{\"scopeLogs\":[{\"logRecords\":["
            + "{\"body\":{\"stringValue\":\"plain\"}},"
            + "{\"body\":{\"stringValue\":\"::{\\\"outputs\\\":{\\\"a\\\":1},\\\"logs\\\":[]}::\"},\"severityNumber\":9}"
            + "]}]}],\"resourceMetrics\":[{}]}}::";

        assertThat(ReplayedLogLine.filter(line)).contains(
            "::{\"otlp\":{\"resourceLogs\":[{\"scopeLogs\":[{\"logRecords\":["
                + "{\"body\":{\"stringValue\":\"::{\\\"outputs\\\":{\\\"a\\\":1}}::\"},\"severityNumber\":9}"
                + "]}]}],\"resourceMetrics\":[{}]}}::"
        );
    }
}
