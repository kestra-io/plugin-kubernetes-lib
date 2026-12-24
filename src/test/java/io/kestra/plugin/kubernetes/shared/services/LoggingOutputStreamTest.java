package io.kestra.plugin.kubernetes.shared.services;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.Test;

import io.kestra.core.models.tasks.runners.AbstractLogConsumer;

import static org.assertj.core.api.Assertions.assertThat;

class LoggingOutputStreamTest {
    @Test
    void stripsTheKubernetesTimestampPrefix() throws Exception {
        var consumer = new CollectingLogConsumer();

        write(consumer, "2026-09-15T10:00:00.123456789Z hello world\n");

        assertThat(consumer.lines).containsExactly("hello world");
    }

    @Test
    void keepsTheMessageVerbatimAfterTheTimestamp() throws Exception {
        var consumer = new CollectingLogConsumer();

        // Splitting on every whitespace run and rejoining used to collapse these into single spaces.
        write(consumer, "2026-09-15T10:00:00.123456789Z column1    column2\n");

        assertThat(consumer.lines).containsExactly("column1    column2");
    }

    @Test
    void keepsAnOtlpFrameIntactSoTheLogMatcherCanParseIt() throws Exception {
        var consumer = new CollectingLogConsumer();
        var frame = "::{\"otlp\":{\"body\":{\"stringValue\":\"a  b\"}}}::";

        write(consumer, "2026-09-15T10:00:00.123456789Z " + frame + "\n");

        assertThat(consumer.lines).containsExactly(frame);
    }

    @Test
    void cutsALineThatNeverEnds() throws Exception {
        var consumer = new CollectingLogConsumer();
        var stream = new LoggingOutputStream(consumer);

        stream.write(("a".repeat(LoggingOutputStream.DEFAULT_MAX_LINE_BYTES + 10) + "\nnext\n").getBytes(StandardCharsets.UTF_8));

        assertThat(consumer.lines).containsExactly(
            "a".repeat(LoggingOutputStream.DEFAULT_MAX_LINE_BYTES), "The previous line was cut at 10485760 bytes.", "next"
        );
    }

    @Test
    void keepsTheFirstLineAfterAReconnectionInTheMiddleOfACutLine() throws Exception {
        var consumer = new CollectingLogConsumer();
        var stream = new LoggingOutputStream(consumer);
        stream.write("a".repeat(LoggingOutputStream.DEFAULT_MAX_LINE_BYTES + 10).getBytes(StandardCharsets.UTF_8));

        stream.onReconnect();
        stream.write("next\n".getBytes(StandardCharsets.UTF_8));

        assertThat(consumer.lines).last().isEqualTo("next");
    }

    @Test
    void keepsALineOfExactlyTheLimitAfterItsTimestamp() throws Exception {
        var consumer = new CollectingLogConsumer();
        var line = "a".repeat(LoggingOutputStream.DEFAULT_MAX_LINE_BYTES);

        write(consumer, "2026-09-15T10:00:00.123456789Z " + line + "\n");

        assertThat(consumer.lines).containsExactly(line);
    }

    @Test
    void doesNotMixTheLineOfAContainerWithACutLineOfAnother() throws Exception {
        var consumer = new CollectingLogConsumer();
        var stream = new LoggingOutputStream(consumer);

        stream.streamOf("main").write("a".repeat(LoggingOutputStream.DEFAULT_MAX_LINE_BYTES + 10).getBytes(StandardCharsets.UTF_8));
        stream.streamOf("sidecar").write("from the sidecar\n".getBytes(StandardCharsets.UTF_8));

        assertThat(consumer.lines).last().isEqualTo("from the sidecar");
    }

    @Test
    void neverLogsAnOutputLineThatIsTooLong() throws Exception {
        var consumer = new CollectingLogConsumer();
        var stream = new LoggingOutputStream(consumer);

        stream.write(("2026-01-01T00:00:00Z ::{\"encryptedOutputs\":\"" + "a".repeat(LoggingOutputStream.DEFAULT_MAX_LINE_BYTES) + "\"}::\n").getBytes(StandardCharsets.UTF_8));

        assertThat(consumer.lines).singleElement().asString().startsWith("A '::{...}::' line longer than");
    }

    @Test
    void leavesALineWithoutATimestampAlone() throws Exception {
        var consumer = new CollectingLogConsumer();

        write(consumer, "not  a  timestamp\n");

        assertThat(consumer.lines).containsExactly("not  a  timestamp");
    }

    @Test
    void emitsAnEmptyMessageForATimestampOnlyLine() throws Exception {
        var consumer = new CollectingLogConsumer();

        write(consumer, "2026-09-15T10:00:00.123456789Z\n");

        assertThat(consumer.lines).containsExactly("");
    }

    @Test
    void tracksTheLatestTimestampSeen() throws Exception {
        var consumer = new CollectingLogConsumer();

        try (var stream = new LoggingOutputStream(consumer)) {
            stream.write("2026-09-15T10:00:02Z later\n".getBytes(StandardCharsets.UTF_8));
            stream.write("2026-09-15T10:00:01Z earlier\n".getBytes(StandardCharsets.UTF_8));
            stream.flush();

            assertThat(stream.getLastTimestamp()).isEqualTo(Instant.parse("2026-09-15T10:00:02Z"));
        }
    }

    @Test
    void resumeAfterDropsLinesAtOrBeforeTheFloorAndSeedsTheLastTimestamp() throws Exception {
        var consumer = new CollectingLogConsumer();
        var floor = Instant.parse("2026-09-15T10:00:02Z");

        try (var stream = new LoggingOutputStream(consumer)) {
            stream.resumeAfter(floor);
            assertThat(stream.getLastTimestamp()).isEqualTo(floor);

            stream.write("""
                2026-09-15T10:00:01Z before
                2026-09-15T10:00:02Z at
                2026-09-15T10:00:03Z after
                """.getBytes(StandardCharsets.UTF_8));
            stream.flush();

            assertThat(stream.getLastTimestamp()).isEqualTo(Instant.parse("2026-09-15T10:00:03Z"));
        }

        assertThat(consumer.lines).containsExactly("after");
    }

    @Test
    void resumeAfterStillPassesOnTheFramesBeforeTheFloorWithoutTheirLogContent() throws Exception {
        var consumer = new CollectingLogConsumer();

        try (var stream = new LoggingOutputStream(consumer)) {
            stream.resumeAfter(Instant.parse("2026-09-15T10:00:02Z"));
            var lines = """
                2026-09-15T10:00:00Z plain
                2026-09-15T10:00:01Z ::{"outputs":{"early":"value"},"logs":[{"level":"INFO","message":"hello"}]}::
                2026-09-15T10:00:02Z ::{"logs":[{"level":"INFO","message":"hello"}]}::
                """.getBytes(StandardCharsets.UTF_8);
            stream.write(lines);
            // fetchFinalLogs reads an overlap again, which must not count a metric twice
            stream.write(lines);
            stream.flush();

            assertThat(stream.getLastTimestamp()).isEqualTo(Instant.parse("2026-09-15T10:00:02Z"));
        }

        assertThat(consumer.lines).containsExactly("::{\"outputs\":{\"early\":\"value\"}}::");
    }

    // Otherwise a quiet pod would have its whole log read again at every refresh.
    @Test
    void readAgainFromStartRestoresTheLastTimestampOnlyOnceBackAtTheFloor() throws Exception {
        var floor = Instant.parse("2026-09-15T10:00:02Z");
        try (var stream = new LoggingOutputStream(new CollectingLogConsumer())) {
            stream.resumeAfter(floor);
            stream.readAgainFromStart();

            stream.write("2026-09-15T10:00:01Z plain\n".getBytes(StandardCharsets.UTF_8));
            assertThat(stream.getLastTimestamp()).isNull();

            stream.write("2026-09-15T10:00:02Z position\n".getBytes(StandardCharsets.UTF_8));
            assertThat(stream.getLastTimestamp()).isEqualTo(floor);
        }
    }

    private static void write(AbstractLogConsumer consumer, String payload) throws Exception {
        try (var stream = new LoggingOutputStream(consumer)) {
            stream.write(payload.getBytes(StandardCharsets.UTF_8));
            stream.flush();
        }
    }

    private static final class CollectingLogConsumer extends AbstractLogConsumer {
        private final List<String> lines = new CopyOnWriteArrayList<>();

        @Override
        public void accept(String line, Boolean isStdErr) {
            lines.add(line);
        }

        @Override
        public void accept(String line, Boolean isStdErr, Instant instant) {
            this.accept(line, isStdErr);
        }
    }
}
