package io.kestra.plugin.kubernetes.shared.services;

import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;

import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.fabric8.kubernetes.client.dsl.base.PatchContext;
import io.fabric8.kubernetes.client.dsl.base.PatchType;

/**
 * Records the last ingested log timestamp on the pod so a resumed attempt skips what was already emitted, best-effort.
 * <p>
 * It only writes the position: a resumed attempt passes {@link #read(Pod)} to one of the {@code resumeAfter} methods of {@link PodLogService}.
 */
public final class LogCheckpoint implements AutoCloseable {
    public static final String ANNOTATION = "kestra.io/last-log-timestamp";
    public static final Duration INTERVAL = Duration.ofSeconds(30);

    private static final long TERMINATION_TIMEOUT_SECONDS = 5;

    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(Thread.ofVirtual().name("k8s-log-checkpoint").factory());
    private final KubernetesClient client;
    private final PodLogService podLogService;
    private final Logger logger;
    private final String namespace;
    private final String name;
    private final boolean saveOnClose;
    // Both confined to the executor thread once the constructor returned.
    private Instant lastPatched;
    private boolean isDisabled;

    public LogCheckpoint(KubernetesClient client, Pod pod, PodLogService podLogService, Logger logger, Duration interval) {
        this(client, pod, podLogService, logger, interval, true);
    }

    /**
     * @param saveOnClose false to skip the final save, typically when the pod is deleted right after
     */
    public LogCheckpoint(KubernetesClient client, Pod pod, PodLogService podLogService, Logger logger, Duration interval, boolean saveOnClose) {
        this.client = client;
        this.podLogService = podLogService;
        this.logger = logger;
        this.namespace = pod.getMetadata().getNamespace();
        this.name = pod.getMetadata().getName();
        this.saveOnClose = saveOnClose;
        this.lastPatched = read(pod).orElse(null);

        executor.scheduleWithFixedDelay(this::checkpoint, interval.toMillis(), interval.toMillis(), TimeUnit.MILLISECONDS);
    }

    /** The position recorded on the pod, empty when there is none or it cannot be parsed. */
    public static Optional<Instant> read(Pod pod) {
        var annotations = pod.getMetadata().getAnnotations();
        if (annotations == null || annotations.get(ANNOTATION) == null) {
            return Optional.empty();
        }
        try {
            return Optional.of(Instant.parse(annotations.get(ANNOTATION)));
        } catch (DateTimeParseException e) {
            return Optional.empty();
        }
    }

    /** Requests a save without waiting for it, ignored once closed. */
    public void saveNow() {
        try {
            executor.execute(this::checkpoint);
        } catch (RejectedExecutionException e) {
            logger.debug("Log checkpoint of pod '{}' is already closed", name);
        }
    }

    private void checkpoint() {
        var stream = podLogService.getOutputStream();
        var current = stream == null ? null : stream.getLastTimestamp();
        if (isDisabled || current == null || current.equals(lastPatched)) {
            return;
        }
        try {
            client.pods().inNamespace(namespace).withName(name).patch(
                PatchContext.of(PatchType.JSON_MERGE),
                "{\"metadata\":{\"annotations\":{\"%s\":\"%s\"}}}".formatted(ANNOTATION, current)
            );
            lastPatched = current;
        } catch (Exception e) {
            var code = e instanceof KubernetesClientException kce ? kce.getCode() : 0;
            isDisabled = code == 403 || code == 404;
            if (code == 403) {
                logger.warn("The service account lacks 'patch' on pods, so the log position of pod '{}' is not recorded and a resumed attempt may repeat logs", name);
            } else {
                logger.debug("Unable to record the last log timestamp on pod '{}'", name, e);
            }
        }
    }

    @Override
    public void close() {
        if (executor.isShutdown()) {
            return;
        }
        // A stopping Worker often arrives here interrupted, which would cancel the final checkpoint, so wait uninterrupted and restore the flag after.
        var wasInterrupted = Thread.interrupted();
        try {
            // Queued behind any running save, the periodic ones are dropped by shutdown().
            if (saveOnClose) {
                saveNow();
            }
            executor.shutdown();
            if (!executor.awaitTermination(TERMINATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            wasInterrupted = true;
        } finally {
            if (wasInterrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
