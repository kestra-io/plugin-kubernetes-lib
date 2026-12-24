package io.kestra.plugin.kubernetes.shared.services;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import io.kestra.core.models.tasks.runners.AbstractLogConsumer;
import io.kestra.core.runners.RunContext;
import io.kestra.core.utils.ThreadMainFactoryBuilder;

import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.fabric8.kubernetes.client.dsl.LogWatch;
import io.fabric8.kubernetes.client.dsl.PodResource;
import lombok.Getter;
import org.slf4j.Logger;

public class PodLogService implements AutoCloseable {
    // Bounds how long close() waits for an in-flight tick before the caller may close the client.
    private static final long TERMINATION_TIMEOUT_SECONDS = 10;
    // Same as the OkHttp backend, which applies the request timeout to each read.
    private static final Duration REPLAY_STALL_TIMEOUT = Duration.ofSeconds(30);

    // Guarded by podLogsLock: the scheduled tick adds watches while close() drains them.
    private final List<LogWatch> podLogs = new ArrayList<>();
    private final Object podLogsLock = new Object();
    private ScheduledExecutorService scheduledExecutor;
    @Getter
    private LoggingOutputStream outputStream;
    private Thread thread;
    private ScheduledFuture<?> scheduledFuture;
    private Clock clock = Clock.systemUTC();
    private long refreshInterval = 30;
    private AbstractLogConsumer logConsumer;
    private final AtomicBoolean closing = new AtomicBoolean(false);
    private Logger logger;
    private Instant resumeFloor;
    private Duration replayStallTimeout = REPLAY_STALL_TIMEOUT;

    public void setLogConsumer(AbstractLogConsumer logConsumer) {
        this.logConsumer = logConsumer;
        if (outputStream == null) {
            outputStream = newOutputStream(logConsumer);
        }
    }

    /**
     * For a resumed attempt: skips lines at or before {@code floor} in every container, so lines a sidecar logged before it are not re-read.
     * <p>
     * This does not recover the outputs of the skipped lines, use
     * {@link #resumeAfter(KubernetesClient, Pod, Instant, RunContext)} or
     * {@link #resumeAfter(KubernetesClient, Pod, String, Instant, RunContext)} for that.
     */
    public void resumeAfter(Instant floor) {
        this.resumeFloor = floor;
        if (outputStream != null) {
            outputStream.resumeAfter(floor, null);
        }
    }

    /**
     * Like {@link #resumeAfter(Instant)}, but first reads the log of {@code containerName} from its start up to
     * {@code floor}, so the outputs and metrics of those lines reach the consumer without their log content.
     * Their assets were already published, so they are only recorded for the lineage the task ends with.
     * If that read fails, stalls or ends before {@code floor}, {@link #watch} and {@link #fetchFinalLogs} read the log from its
     * start instead, still without logging the lines up to {@code floor} again. Call it after {@link #setLogConsumer}
     * and before {@link #watch}.
     * <p>
     * Only the log file the kubelet currently serves can be read: outputs in a file it already rotated are not recovered.
     */
    public void resumeAfter(KubernetesClient client, Pod pod, String containerName, Instant floor, RunContext runContext) {
        seedResumeFloor(floor, runContext);

        try {
            var last = replayContainerLog(client, pod, containerName, floor);
            // The API server ends the response normally when it loses the kubelet, and the line at the floor is always in a full log.
            if (last == null || last.isBefore(floor)) {
                throw new EOFException("the log ended before " + floor);
            }
        } catch (IOException | KubernetesClientException e) {
            readAgainFromStart(pod, runContext, e);
        }
    }

    /**
     * Like {@link #resumeAfter(KubernetesClient, Pod, String, Instant, RunContext)}, for every container of the pod, which all share the
     * {@code floor}. Containers that never started according to the status of {@code pod} are skipped. A container may end before the
     * {@code floor}: the log is only read from its start when a read fails or stalls, or when no container reaches the {@code floor}.
     */
    public void resumeAfter(KubernetesClient client, Pod pod, Instant floor, RunContext runContext) {
        seedResumeFloor(floor, runContext);

        try {
            var isFloorReached = false;
            for (var container : pod.getSpec().getContainers()) {
                if (!hasStarted(pod, container.getName())) {
                    continue;
                }
                var last = replayContainerLog(client, pod, container.getName(), floor);
                isFloorReached |= last != null && !last.isBefore(floor);
            }
            if (!isFloorReached) {
                throw new EOFException("no container log reaches " + floor);
            }
        } catch (IOException | KubernetesClientException e) {
            readAgainFromStart(pod, runContext, e);
        }
    }

    private void seedResumeFloor(Instant floor, RunContext runContext) {
        Objects.requireNonNull(outputStream, "setLogConsumer() must be called before resumeAfter().");
        resumeFloor = floor;
        outputStream.useMaxLineLengthOf(runContext);
        outputStream.resumeAfter(floor, assets -> ReplayedAssets.record(runContext, assets));
    }

    private void readAgainFromStart(Pod pod, RunContext runContext, Exception cause) {
        outputStream.readAgainFromStart();
        // An interrupted read means the task is being stopped, not that the log is unreadable.
        if (!Thread.currentThread().isInterrupted()) {
            runContext.logger().warn(
                "Unable to read the log of pod '{}' up to the recorded position, reading it again from its start: {}",
                pod.getMetadata().getName(), cause.getMessage()
            );
        }
    }

    // The log of a container which never started cannot be requested, one waiting to restart still has its previous one.
    private static boolean hasStarted(Pod pod, String containerName) {
        return pod.getStatus() != null && pod.getStatus().getContainerStatuses().stream()
            .filter(status -> containerName.equals(status.getName()))
            .anyMatch(status -> (status.getState() != null && (status.getState().getRunning() != null || status.getState().getTerminated() != null))
                || (status.getLastState() != null && status.getLastState().getTerminated() != null));
    }

    private Instant replayContainerLog(KubernetesClient client, Pod pod, String containerName, Instant floor) throws IOException {
        try (
            var log = new BufferedInputStream(
                new StallGuardInputStream(
                    PodService.podRef(client, pod)
                        .inContainer(containerName)
                        // See withReadyWaitTimeout(0) comment on watchLog() below.
                        .withReadyWaitTimeout(0)
                        .usingTimestamps()
                        .getLogInputStream(),
                    replayStallTimeout
                )
            )
        ) {
            return replay(log, floor);
        }
    }

    // Splits on '\n' only, like LoggingOutputStream: a '\r' belongs to the line. Returns the last timestamp read, or null.
    private Instant replay(InputStream log, Instant floor) throws IOException {
        Instant last = null;
        var line = new ByteArrayOutputStream();
        int next;
        while ((next = log.read()) != -1) {
            if (next != '\n') {
                if (line.size() <= outputStream.maxLineBytes() + LoggingOutputStream.MAX_TIMESTAMP_BYTES) {
                    line.write(next);
                }
                continue;
            }
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedIOException("Interrupted while reading the log");
            }
            var timestamp = outputStream.replay(line.toByteArray());
            if (timestamp != null) {
                last = timestamp;
                if (last.isAfter(floor)) {
                    return last;
                }
            }
            line.reset();
        }
        var timestamp = outputStream.replay(line.toByteArray());
        return timestamp != null ? timestamp : last;
    }

    private LoggingOutputStream newOutputStream(AbstractLogConsumer logConsumer) {
        var stream = new LoggingOutputStream(logConsumer);
        if (resumeFloor != null) {
            stream.resumeAfter(resumeFloor, null);
        }
        return stream;
    }

    // Visible for testing
    void setClock(Clock clock) {
        this.clock = clock;
    }

    // Visible for testing
    void setReplayStallTimeout(Duration replayStallTimeout) {
        this.replayStallTimeout = replayStallTimeout;
    }

    // Visible for testing
    void setRefreshInterval(long refreshInterval) {
        this.refreshInterval = refreshInterval;
    }

    /**
     * Watches logs from every container of the pod.
     */
    public final void watch(KubernetesClient client, Pod pod, AbstractLogConsumer logConsumer, RunContext runContext) {
        watch(client, pod, logConsumer, runContext, null);
    }

    /**
     * Watches pod logs, restricted to {@code containerName} when non-null, all containers otherwise.
     */
    public final void watch(KubernetesClient client, Pod pod, AbstractLogConsumer logConsumer, RunContext runContext, String containerName) {

        var logger = runContext.logger();
        this.logger = logger;

        closing.set(false);
        scheduledExecutor = Executors.newSingleThreadScheduledExecutor(ThreadMainFactoryBuilder.build("k8s-log"));
        setLogConsumer(logConsumer);
        outputStream.useMaxLineLengthOf(runContext);
        AtomicBoolean started = new AtomicBoolean(false);
        AtomicReference<Instant> lastReconnection = new AtomicReference<>(Instant.now(clock));
        AtomicReference<String> lastReconnectLogKey = new AtomicReference<>();
        // The task runs with initial delay 0, so its first tick can fire before the
        // scheduleAtFixedRate() return value is assigned. The 404 branch publishes its
        // cancel intent through stopRequested BEFORE reading futureRef, and the scheduling
        // thread publishes futureRef BEFORE reading stopRequested - whichever side loses
        // the race, at least one of them observes the other and performs the cancel.
        AtomicReference<ScheduledFuture<?>> futureRef = new AtomicReference<>();
        AtomicBoolean stopRequested = new AtomicBoolean(false);

        scheduledFuture = scheduledExecutor.scheduleAtFixedRate(
            () ->
            {
                Instant lastTimestamp = outputStream.getLastTimestamp() == null ? null : Instant.from(outputStream.getLastTimestamp());
                boolean forceReconnect = Instant.now(clock).isAfter(lastReconnection.get().plus(Duration.ofHours(3)));
                boolean staleLogs = lastTimestamp == null || lastTimestamp.isBefore(Instant.now(clock).minus(Duration.ofMinutes(10)));

                if (!started.get() || forceReconnect || staleLogs) {
                    if (!started.get()) {
                        started.set(true);
                    } else {
                        if (forceReconnect) {
                            logger.trace("Connection is over 3 hours old, forcing reconnect to prevent kubelet disconnect.");
                        } else {
                            String reconnectLogKey = "stale:" + String.valueOf(lastTimestamp);
                            if (!Objects.equals(lastReconnectLogKey.get(), reconnectLogKey)) {
                                logger.trace("No log since '{}', reconnecting", lastTimestamp == null ? "unknown" : lastTimestamp.toString());
                                lastReconnectLogKey.set(reconnectLogKey);
                            }
                        }
                    }

                    lastReconnection.set(Instant.now(clock));

                    if (closing.get()) {
                        return;
                    }
                    closePodLogs();
                    outputStream.onReconnect();

                    PodResource podResource = PodService.podRef(client, pod);

                    var containers = pod
                        .getSpec()
                        .getContainers()
                        .stream()
                        .filter(container -> containerName == null || containerName.equals(container.getName()))
                        .toList();

                    if (containers.isEmpty() && containerName != null) {
                        logger.warn("Unable to find container {}, no logs will be reported", containerName);
                    }

                    containers.forEach(container ->
                    {
                        try {
                            LogWatch watch = podResource
                                    .inContainer(container.getName())
                                    // The runner already waits for the pod to become Ready with its full
                                    // waitUntilRunning budget (PodService#waitForPodReady /
                                    // waitForContainersStartedOrCompleted) before log streaming starts, so
                                    // fabric8's internal pod-Ready re-wait here is redundant dead-time. Left
                                    // enabled, it defaults to the global 30s request timeout set in
                                    // PodService#client() and silently truncates that budget. This path already
                                    // tolerates transient stream failures via the scheduled re-poll / 404
                                    // handling above, so attaching without the redundant ready-wait is safe.
                                    .withReadyWaitTimeout(0)
                                    .usingTimestamps()
                                    .sinceTime(
                                        lastTimestamp != null ? lastTimestamp.plusNanos(1).toString() : null
                                    )
                                    .watchLog(outputStream.streamOf(container.getName()));
                            registerPodLog(watch);
                        } catch (KubernetesClientException e) {
                            if (e.getCode() == 404) {
                                logger.info("Pod no longer exists, stopping log collection");
                                // Publish intent first, then read the reference (see handshake comment above).
                                stopRequested.set(true);
                                ScheduledFuture<?> future = futureRef.get();
                                if (future != null) {
                                    future.cancel(false);
                                }
                            } else {
                                throw e;
                            }
                        }
                    });
                } else {
                    lastReconnectLogKey.set(null);
                }
            },
            0,
            refreshInterval,
            TimeUnit.SECONDS
        );
        futureRef.set(scheduledFuture);
        // Publish the reference first, then check the intent (see handshake comment above).
        if (stopRequested.get()) {
            scheduledFuture.cancel(false);
        }

        // look at exception on the main thread
        thread = Thread.ofVirtual().name("k8s-listener").start(
            () ->
            {
                try {
                    scheduledFuture.get();
                } catch (CancellationException e) {
                    if (!closing.get()) {
                        logger.debug("{} cancelled", this.getClass().getName(), e);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    if (!closing.get()) {
                        logger.debug("{} interrupted", this.getClass().getName(), e);
                    }
                } catch (ExecutionException e) {
                    logger.error("{} exception", this.getClass().getName(), e);
                }
            }
        );
    }

    public void fetchFinalLogs(KubernetesClient client, Pod pod, RunContext runContext) {
        if (outputStream == null) {
            if (logConsumer == null) {
                // Loud on purpose: a silent return here previously cost two escalations to diagnose.
                runContext.logger().warn(
                    "Cannot fetch final logs for pod '{}': no log consumer was set, container output for this pod will be lost. "
                    + "This indicates setLogConsumer() was not called before fetchFinalLogs().",
                    pod.getMetadata().getName()
                );
                return;
            }
            outputStream = newOutputStream(logConsumer);
        }
        outputStream.useMaxLineLengthOf(runContext);

        Instant lastTimestamp = outputStream.getLastTimestamp();
        Instant lookbackTime = lastTimestamp != null ? lastTimestamp.minus(Duration.ofSeconds(60)) : null;

        // Hybrid approach: fetch logs since (lastTimestamp - 60s) to catch any missed by watchLog()
        // - Provides 60s safety buffer for multi-container out-of-order logs and K8s API delays
        // - Uses lastTimestamp as anchor for unbounded lookback when watchLog() failures are prolonged
        // - Hash-based deduplication efficiently handles the increased overlap
        runContext.logger().debug(
            "Fetching final logs since lookbackTime={} (lastTimestamp={} minus 60s)",
            lookbackTime,
            lastTimestamp
        );

        PodResource podResource = PodService.podRef(client, pod);

        if (pod.getSpec().getContainers().stream().noneMatch(container ->
        {
            var source = "final/" + container.getName();
            var stream = outputStream.streamOf(source);
            var received = false;
            // Streamed, as the log of a container can be larger than the heap.
            try (
                var log = new StallGuardInputStream(
                    podResource
                        .inContainer(container.getName())
                        // See withReadyWaitTimeout(0) comment on watchLog() above: the pod is already
                        // known Ready by the time we fetch final logs, so skip fabric8's redundant
                        // internal pod-Ready wait to avoid inheriting the 30s global request timeout.
                        .withReadyWaitTimeout(0)
                        .usingTimestamps()
                        .sinceTime(lookbackTime != null ? lookbackTime.toString() : null)
                        .getLogInputStream(),
                    replayStallTimeout
                )
            ) {
                var buffer = new byte[8192];
                for (int read; (read = log.read(buffer)) != -1; ) {
                    stream.write(buffer, 0, read);
                    received |= read > 0;
                }
                stream.flush();
                if (!received) {
                    runContext.logger().debug("No logs returned for container '{}'", container.getName());
                }
            } catch (IOException e) {
                outputStream.discard(source);
                runContext.logger().error("Failed to fetch final logs for container '{}'", container.getName(), e);
            }
            return received;
        })) {
            // if no container logs were found, the pod likely never started.
            // we fall back to Kubernetes pod events
            fetchPodEvents(client, pod, runContext);
        }
    }

    private void fetchPodEvents(KubernetesClient client, Pod pod, RunContext runContext) {
        try {
            var events = client.v1().events()
                .inNamespace(pod.getMetadata().getNamespace())
                .withField("involvedObject.name", pod.getMetadata().getName())
                .list()
                .getItems();

            if (events.isEmpty()) {
                runContext.logger().warn("No container logs and no pod events found for pod '{}'", pod.getMetadata().getName());
                return;
            }

            runContext.logger().info("No container logs available. Pod events:");
            for (var event : events) {
                outputStream.write(("[pod-event] " + event.getReason() + ": " + event.getMessage() + "\n").getBytes());
            }
            outputStream.flush();
        } catch (Exception e) {
            runContext.logger().error("Failed to fetch pod events for '{}'", pod.getMetadata().getName(), e);
        }
    }

    @Override
    public void close() throws IOException {
        closing.set(true);

        if (outputStream != null) {
            outputStream.flush();
            outputStream.close();
        }

        // Ensure the scheduled task reaches a terminal state to avoid blocking on future.get() in the listener
        if (scheduledFuture != null) {
            try {
                scheduledFuture.cancel(true);
            } catch (Exception ignore) {
                // best-effort cancellation
            }
        }

        if (scheduledExecutor != null) {
            scheduledExecutor.shutdownNow();
            // Let an in-flight tick finish registering its watch before the drain below.
            try {
                if (!scheduledExecutor.awaitTermination(TERMINATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                    logger.warn("Log collection executor did not terminate within {}s", TERMINATION_TIMEOUT_SECONDS);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        // A watch registered after this drain is closed by registerPodLog() itself.
        closePodLogs();

        if (thread != null) {
            thread.interrupt();
            thread = null;
        }
    }

    private void registerPodLog(LogWatch watch) {
        synchronized (podLogsLock) {
            if (!closing.get()) {
                podLogs.add(watch);
                return;
            }
        }
        // The service is closing: nobody will drain this watch, so close it right here.
        watch.close();
    }

    private void closePodLogs() {
        List<LogWatch> toClose;
        synchronized (podLogsLock) {
            toClose = new ArrayList<>(podLogs);
            podLogs.clear();
        }
        toClose.forEach(LogWatch::close);
    }
}
