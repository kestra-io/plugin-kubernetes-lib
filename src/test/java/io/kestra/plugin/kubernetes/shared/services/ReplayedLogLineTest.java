package io.kestra.plugin.kubernetes.shared.services;

import java.util.List;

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
