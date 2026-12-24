package io.kestra.plugin.kubernetes.shared.services;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;

import com.fasterxml.jackson.databind.JsonNode;

import io.kestra.core.models.tasks.runners.AbstractLogConsumer;
import io.kestra.core.runners.RunContext;

/**
 * Output stream for Kubernetes pod logs with hash-based deduplication.
 * <p>
 * Prevents duplicate logs when both watchLog() streaming and fetchFinalLogs() batch retrieval
 * deliver the same log lines. Uses hash of complete line (timestamp + content) for memory
 * efficiency (~4 bytes per log). Thread-safe for multi-container pods.
 * <p>
 * <b>Timestamp Handling:</b> Original Kubernetes log timestamps (RFC3339 format) are parsed and
 * tracked internally in {@link #lastTimestamp} for reconnection logic, but are stripped from
 * messages before passing to the log consumer. This means {@link io.kestra.core.models.executions.LogEntry}
 * timestamps will reflect queue processing time, not the original log generation time from the pod.
 * For timing analysis, use {@link #getLastTimestamp()} which returns the original Kubernetes timestamp.
 */
public class LoggingOutputStream extends java.io.OutputStream {
    // A container can write without ever ending the line, which would otherwise fill the heap.
    static final int DEFAULT_MAX_LINE_BYTES = 10 * 1024 * 1024;
    // Longer than any RFC3339 timestamp with its separator.
    static final int MAX_TIMESTAMP_BYTES = 40;

    private final AbstractLogConsumer logConsumer;
    private volatile Instant lastTimestamp;
    private volatile Instant resumeFloor;
    // Null when the ::{...}:: lines before the floor are dropped too.
    private Consumer<JsonNode> replayedAssets;
    private final Set<Integer> writtenLogs = Collections.synchronizedSet(new HashSet<>());
    private final LineBuffer ownLine = new LineBuffer();
    private final LineBuffer replayedLine = new LineBuffer();
    // Guarded by the instance monitor.
    private final Map<String, LineBuffer> containerLines = new HashMap<>();
    private volatile int maxLineBytes = DEFAULT_MAX_LINE_BYTES;
    private volatile boolean isMaxLineConfigurable = false;

    // Rate limiting: track last emission time to prevent overwhelming async queue
    private volatile long lastEmissionNanos = 0;
    private static final long MIN_DELAY_BETWEEN_EMISSIONS_NANOS = 2_000_000; // 2ms

    /**
     * Creates a new logging output stream.
     *
     * @param logConsumer the consumer that receives deduplicated log lines
     */
    public LoggingOutputStream(AbstractLogConsumer logConsumer) {
        this.logConsumer = logConsumer;
    }

    /**
     * Returns the most recent timestamp seen in log lines.
     *
     * @return the most recent timestamp seen, or the resume floor if no newer line was written, or null
     */
    public Instant getLastTimestamp() {
        // volatile read is sufficient, writers (send and resumeAfter) hold the instance monitor
        return lastTimestamp;
    }

    /** Drops lines timestamped at or before {@code floor}, except the {@code ::{...}::} ones stripped of their log content and assets, from every container, and seeds {@link #getLastTimestamp()} with it. */
    public synchronized void resumeAfter(Instant floor) {
        resumeAfter(floor, assets -> {});
    }

    /**
     * @param replayedAssets receives the assets of the {@code ::{...}::} lines, or null to drop these lines too. Needed when they are not read before the live
     *        ones, as an old output met later, by the overlap of the final fetch, would replace a newer value.
     */
    synchronized void resumeAfter(Instant floor, Consumer<JsonNode> replayedAssets) {
        this.resumeFloor = Objects.requireNonNull(floor, "The resume floor must not be null.");
        this.replayedAssets = replayedAssets;
        if (lastTimestamp == null || floor.isAfter(lastTimestamp)) {
            lastTimestamp = floor;
        }
    }

    /** Applies the {@code kestra.tasks.logs.max-line-length} of the server, counted in bytes here. */
    void useMaxLineLengthOf(RunContext runContext) {
        try {
            // Called by reflection, as the core of the server may be older than this setting.
            maxLineBytes = (int) AbstractLogConsumer.class.getMethod("maxLineLength", RunContext.class).invoke(null, runContext);
            isMaxLineConfigurable = true;
        } catch (ReflectiveOperationException e) {
            maxLineBytes = DEFAULT_MAX_LINE_BYTES;
        }
    }

    int maxLineBytes() {
        return maxLineBytes;
    }

    /** Keeps the first line of a new connection when the previous one was lost in the middle of a line that is skipped. */
    synchronized void onReconnect() {
        ownLine.isSkipped = false;
        containerLines.values().forEach(line -> line.isSkipped = false);
    }

    /**
     * A stream with its own line buffer, as the lines of several containers would otherwise be mixed up. Its lines are
     * deduplicated with those of the other streams. Closing it does nothing.
     */
    synchronized java.io.OutputStream streamOf(String source) {
        return containerLines.computeIfAbsent(source, ignored -> new LineBuffer());
    }

    /** Forgets the last timestamp, so the log is read again from its start. The floor still applies: only the frames before it are passed on. */
    synchronized void readAgainFromStart() {
        this.lastTimestamp = null;
    }

    /**
     * Handles a line read back from before the resume floor.
     *
     * @return the timestamp of the line, which is not consumed when newer than the floor, or null if it has none
     */
    synchronized Instant replay(byte[] line) {
        var timestamp = parseTimestamp(splitTimestamp(new String(line).trim())[0]);
        // A line without a timestamp is a kubelet notice rather than container output.
        if (timestamp != null && !timestamp.isAfter(resumeFloor)) {
            for (var b : line) {
                append(replayedLine, b);
            }
            send(replayedLine, false);
        }
        return timestamp;
    }

    @Override
    public synchronized void write(int b) {
        append(ownLine, (byte) b);
    }

    /**
     * Writes a portion of a byte array to the stream.
     * Ensures atomic line processing to prevent log corruption from concurrent container streams.
     *
     * @param b the byte array
     * @param off the start offset in the data
     * @param len the number of bytes to write
     * @throws IOException if an I/O error occurs
     */
    @Override
    public synchronized void write(byte[] b, int off, int len) throws IOException {
        append(ownLine, b, off, len);
    }

    // Scans inline rather than through write(int), which would re-enter the monitor for every byte.
    private synchronized void append(LineBuffer line, byte[] b, int off, int len) {
        for (int i = 0; i < len; i++) {
            append(line, b[off + i]);
        }
    }

    // The caller must hold the instance monitor.
    private void append(LineBuffer line, byte b) {
        if (b == '\n') {
            send(line, false);
            return;
        }
        if (line.isSkipped) {
            return;
        }
        // The timestamp added by Kubernetes does not count in the length of the line.
        if (line.bytes.size() - line.timestampBytes >= maxLineBytes) {
            send(line, true);
            line.isSkipped = true;
            return;
        }
        line.bytes.write(b);
        if (b == ' ' && !line.hasSpace) {
            line.hasSpace = true;
            if (line.bytes.size() <= MAX_TIMESTAMP_BYTES && parseTimestamp(line.bytes.toString().trim()) != null) {
                line.timestampBytes = line.bytes.size();
            }
        }
    }

    private synchronized void send(LineBuffer line, boolean truncated) {
        line.isSkipped = false;
        if (line.bytes.size() == 0) {
            return;
        }

        String lineWithTimestamp = line.bytes.toString().trim();
        line.bytes.reset();
        line.timestampBytes = 0;
        line.hasSpace = false;

        if (lineWithTimestamp.isEmpty()) {
            return;
        }

        var parts = splitTimestamp(lineWithTimestamp);
        var newTimestamp = parseTimestamp(parts[0]);
        // Without a valid timestamp, use the line as-is
        var message = newTimestamp == null ? lineWithTimestamp : parts.length > 1 ? parts[1] : "";

        if (resumeFloor != null && newTimestamp != null && !newTimestamp.isAfter(resumeFloor)) {
            // Back at the position after readAgainFromStart(), later reads can start from here.
            if (lastTimestamp == null && newTimestamp.equals(resumeFloor)) {
                lastTimestamp = resumeFloor;
            }
            if (replayedAssets == null) {
                return;
            }
            // Only the ::{...}:: lines are passed on again, the rest costs no deduplication memory.
            var replayed = ReplayedLogLine.filter(message);
            if (replayed.isPresent() && writtenLogs.add(lineWithTimestamp.hashCode())) {
                replayed.get().assets().forEach(replayedAssets);
                replayed.get().line().ifPresent(this::emit);
            }
            return;
        }

        // Hash-based deduplication: use hash of complete line (timestamp + content)
        // Memory efficient: ~4 bytes per log instead of ~100 bytes
        if (!writtenLogs.add(lineWithTimestamp.hashCode())) {
            // This line was already written - skip duplicate
            return;
        }

        // Only update lastTimestamp if the new timestamp is newer (handles out-of-order log arrivals)
        if (newTimestamp != null && (lastTimestamp == null || newTimestamp.isAfter(lastTimestamp))) {
            lastTimestamp = newTimestamp;
        }

        // The start of a ::{...}:: line is not logged, as it may carry encrypted outputs that can no longer be redacted.
        if (truncated && message.startsWith("::{")) {
            emit("A '::{...}::' line longer than " + maxLineBytes + " bytes was ignored. Write large outputs to a file and declare it in 'outputFiles'"
                + (isMaxLineConfigurable ? ", or increase 'kestra.tasks.logs.max-line-length'." : "."));
            return;
        }
        emit(message);
        if (truncated) {
            emit("The previous line was cut at " + maxLineBytes + " bytes.");
        }
    }

    // Split on the FIRST whitespace run only, to strip the ISO timestamp prefix k8s injects. Splitting on
    // every run and rejoining with a single space would rewrite the message itself, collapsing any run of
    // spaces the command actually emitted.
    private static String[] splitTimestamp(String line) {
        return line.split("\\s+", 2);
    }

    private static Instant parseTimestamp(String value) {
        try {
            return Instant.parse(value);
        } catch (DateTimeParseException ignored) {
            return null;
        }
    }

    private void emit(String message) {
        // Rate limiting: add small delay between emissions to prevent overwhelming async queue
        long now = System.nanoTime();
        long timeSinceLastEmission = now - lastEmissionNanos;

        if (lastEmissionNanos > 0 && timeSinceLastEmission < MIN_DELAY_BETWEEN_EMISSIONS_NANOS) {
            long sleepNanos = MIN_DELAY_BETWEEN_EMISSIONS_NANOS - timeSinceLastEmission;
            try {
                Thread.sleep(sleepNanos / 1_000_000, (int) (sleepNanos % 1_000_000));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        lastEmissionNanos = System.nanoTime();

        // we have no way to know that a log is from stdErr so with Kubernetes all logs will always be INFO
        logConsumer.accept(message, false);
    }

    @Override
    public synchronized void flush() throws IOException {
        sendAll();
        super.flush();
    }

    private void sendAll() {
        send(ownLine, false);
        containerLines.values().forEach(line -> send(line, false));
    }

    /**
     * Closes the stream and releases resources.
     * Flushes any remaining buffered content and clears the deduplication set.
     *
     * @throws IOException if an I/O error occurs
     */
    @Override
    public synchronized void close() throws IOException {
        sendAll();
        writtenLogs.clear();
        super.close();
    }

    /** Drops the unfinished line of a stream whose read failed, as it may be the start of a {@code ::{...}::} one. */
    synchronized void discard(String source) {
        containerLines.remove(source);
    }

    private class LineBuffer extends java.io.OutputStream {
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        private int timestampBytes = 0;
        private boolean hasSpace = false;
        // Skipped rather than split, as the next parts would have no timestamp to deduplicate and resume them by.
        private boolean isSkipped = false;

        @Override
        public void write(int b) {
            synchronized (LoggingOutputStream.this) {
                append(this, (byte) b);
            }
        }

        @Override
        public void write(byte[] b, int off, int len) {
            append(this, b, off, len);
        }

        @Override
        public void flush() {
            send(this, false);
        }
    }
}