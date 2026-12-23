package io.kestra.plugin.kubernetes.shared.services;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.slf4j.Logger;

import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.fabric8.kubernetes.client.dsl.MixedOperation;
import io.fabric8.kubernetes.client.dsl.NonNamespaceOperation;
import io.fabric8.kubernetes.client.dsl.PodResource;
import io.fabric8.kubernetes.client.dsl.base.PatchContext;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class LogCheckpointTest {
    private static final Instant TIMESTAMP = Instant.parse("2026-09-15T10:00:02Z");

    private final KubernetesClient client = mock(KubernetesClient.class);
    private final PodResource podResource = mock(PodResource.class);
    private final PodLogService podLogService = mock(PodLogService.class);
    private final LoggingOutputStream stream = mock(LoggingOutputStream.class);
    private final Logger logger = mock(Logger.class);

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        MixedOperation<Pod, ?, PodResource> pods = mock(MixedOperation.class);
        NonNamespaceOperation<Pod, ?, PodResource> namespaced = mock(NonNamespaceOperation.class);
        Mockito.<MixedOperation<Pod, ?, PodResource>> when(client.pods()).thenReturn(pods);
        Mockito.<NonNamespaceOperation<Pod, ?, PodResource>> when(pods.inNamespace("default")).thenReturn(namespaced);
        when(namespaced.withName("p")).thenReturn(podResource);
        when(podLogService.getOutputStream()).thenReturn(stream);
        when(stream.getLastTimestamp()).thenReturn(TIMESTAMP);
    }

    private static Pod podWith(Map<String, String> annotations) {
        return new PodBuilder()
            .withMetadata(new ObjectMetaBuilder().withNamespace("default").withName("p").withAnnotations(annotations).build())
            .build();
    }

    private LogCheckpoint checkpoint(Duration interval, boolean saveOnClose) {
        return new LogCheckpoint(client, podWith(null), podLogService, logger, interval, saveOnClose);
    }

    @Test
    void readsTheRecordedPositionAndIgnoresAMissingOrMalformedOne() {
        assertThat(LogCheckpoint.read(podWith(Map.of(LogCheckpoint.ANNOTATION, TIMESTAMP.toString())))).contains(TIMESTAMP);
        assertThat(LogCheckpoint.read(podWith(null))).isEmpty();
        assertThat(LogCheckpoint.read(podWith(Map.of(LogCheckpoint.ANNOTATION, "garbage")))).isEmpty();
    }

    @Test
    void patchesTheLastLogTimestampOnlyWhenItChangedAndSurvivesAFailedPatch() throws Exception {
        when(podResource.patch(any(PatchContext.class), anyString()))
            .thenThrow(new RuntimeException("api down"))
            .thenReturn(null);

        try (var checkpoint = checkpoint(Duration.ofMillis(50), true)) {
            verify(podResource, timeout(5_000).times(2)).patch(any(PatchContext.class), contains(TIMESTAMP.toString()));
            Thread.sleep(300);
        }

        // the failed first patch is retried, the successful second one is not repeated
        var body = ArgumentCaptor.forClass(String.class);
        verify(podResource, times(2)).patch(any(PatchContext.class), body.capture());
        assertThat(body.getValue()).isEqualTo("{\"metadata\":{\"annotations\":{\"kestra.io/last-log-timestamp\":\"2026-09-15T10:00:02Z\"}}}");
    }

    @Test
    void doesNotPatchThePositionThePodAlreadyHolds() {
        var pod = podWith(Map.of(LogCheckpoint.ANNOTATION, TIMESTAMP.toString()));

        new LogCheckpoint(client, pod, podLogService, logger, Duration.ofHours(1)).close();

        verify(podResource, never()).patch(any(PatchContext.class), anyString());
    }

    @Test
    void stopsPatchingAndWarnsOnceWhenTheServiceAccountIsForbidden() throws Exception {
        when(podResource.patch(any(PatchContext.class), anyString())).thenThrow(new KubernetesClientException("forbidden", 403, null));
        var changing = new AtomicReference<>(TIMESTAMP);
        when(stream.getLastTimestamp()).thenAnswer(i -> changing.get());

        try (var checkpoint = checkpoint(Duration.ofMillis(50), true)) {
            verify(podResource, timeout(5_000).times(1)).patch(any(PatchContext.class), anyString());
            changing.set(TIMESTAMP.plusSeconds(7));
            checkpoint.saveNow();
            Thread.sleep(300);
        }

        verify(podResource, times(1)).patch(any(PatchContext.class), anyString());
        verify(logger, times(1)).warn(contains("lacks 'patch'"), eq("p"));
    }

    @Test
    void stopsPatchingSilentlyWhenThePodIsGone() throws Exception {
        when(podResource.patch(any(PatchContext.class), anyString())).thenThrow(new KubernetesClientException("gone", 404, null));

        try (var checkpoint = checkpoint(Duration.ofMillis(50), true)) {
            verify(podResource, timeout(5_000).times(1)).patch(any(PatchContext.class), anyString());
            Thread.sleep(300);
        }

        verify(podResource, times(1)).patch(any(PatchContext.class), anyString());
        verify(logger, never()).warn(anyString(), Mockito.<Object> any());
    }

    @Test
    @Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void saveNowDoesNotWaitForThePatch() throws Exception {
        var release = new CountDownLatch(1);
        var patched = new CountDownLatch(1);
        when(podResource.patch(any(PatchContext.class), anyString())).thenAnswer(i ->
        {
            release.await();
            patched.countDown();
            return null;
        });

        try (var checkpoint = checkpoint(Duration.ofHours(1), false)) {
            checkpoint.saveNow();
            assertThat(patched.getCount()).isEqualTo(1);
            release.countDown();
            assertThat(patched.await(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void ignoresSaveNowOnceClosed() throws Exception {
        var checkpoint = checkpoint(Duration.ofHours(1), false);
        checkpoint.close();

        checkpoint.saveNow();
        checkpoint.close();
        Thread.sleep(200);

        verify(podResource, never()).patch(any(PatchContext.class), anyString());
    }

    @Test
    void savesOnCloseUnlessAskedNotTo() {
        checkpoint(Duration.ofHours(1), false).close();
        verify(podResource, never()).patch(any(PatchContext.class), anyString());

        checkpoint(Duration.ofHours(1), true).close();
        verify(podResource, times(1)).patch(any(PatchContext.class), contains(TIMESTAMP.toString()));
    }

    @Test
    void recordsTheFinalPositionWhenClosedFromAnInterruptedThread() {
        var isPatched = new AtomicBoolean();
        when(podResource.patch(any(PatchContext.class), anyString())).thenAnswer(i ->
        {
            Thread.sleep(200);
            isPatched.set(true);
            return null;
        });

        var checkpoint = checkpoint(Duration.ofHours(1), true);
        Thread.currentThread().interrupt();
        checkpoint.close();

        assertThat(Thread.interrupted()).isTrue();
        assertThat(isPatched).isTrue();
    }
}
