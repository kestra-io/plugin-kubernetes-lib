package io.kestra.plugin.kubernetes.shared.services;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.Test;
import org.slf4j.Logger;

import io.kestra.core.models.tasks.runners.AbstractLogConsumer;
import io.kestra.core.runners.RunContext;

import io.fabric8.kubernetes.api.model.ContainerStatus;
import io.fabric8.kubernetes.api.model.ContainerStatusBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@EnableKubernetesMockClient
class PodLogServiceResumeAllContainersTest {
    private static final Instant FLOOR = Instant.parse("2026-09-15T10:00:05Z");
    private static final String FIRST_OUTPUT = "::{\"outputs\":{\"a\":1}}::";
    private static final String SECOND_OUTPUT = "::{\"outputs\":{\"b\":2}}::";

    KubernetesMockServer server;
    KubernetesClient client;

    private final CopyOnWriteArrayList<String> lines = new CopyOnWriteArrayList<>();
    private final Logger logger = mock(Logger.class);

    @Test
    void recoversTheOutputsOfEveryContainerWhenOneStoppedLoggingBeforeThePosition() throws Exception {
        // no trailing newline on the quiet container: its last line must not be glued to the next one
        expectLog("quiet", 200, "2026-09-15T10:00:00Z old\n2026-09-15T10:00:01Z " + FIRST_OUTPUT);
        expectLog("main", 200, "2026-09-15T10:00:02Z " + SECOND_OUTPUT + "\n2026-09-15T10:00:05Z position\n2026-09-15T10:00:07Z new\n");

        try (var svc = resume(pod(running("quiet"), running("main")))) {
            assertThat(svc.getOutputStream().getLastTimestamp()).isEqualTo(FLOOR);
        }

        assertThat(lines).containsExactly(FIRST_OUTPUT, SECOND_OUTPUT);
        verify(logger, never()).warn(anyString(), anyString(), anyString());
    }

    @Test
    void skipsContainersWhichNeverStarted() throws Exception {
        expectLog("main", 200, "2026-09-15T10:00:00Z " + FIRST_OUTPUT + "\n2026-09-15T10:00:05Z position\n");
        var waiting = new ContainerStatusBuilder().withName("waiting").withNewState().withNewWaiting().endWaiting().endState().build();

        try (var svc = resume(pod(waiting, running("main"), null))) {
            assertThat(svc.getOutputStream().getLastTimestamp()).isEqualTo(FLOOR);
        }

        assertThat(lines).containsExactly(FIRST_OUTPUT);
        verify(logger, never()).warn(anyString(), anyString(), anyString());
    }

    @Test
    void readsTheLogOfAContainerWaitingToRestart() throws Exception {
        expectLog("crashing", 200, "2026-09-15T10:00:00Z " + FIRST_OUTPUT + "\n2026-09-15T10:00:05Z position\n");
        var crashing = new ContainerStatusBuilder().withName("crashing")
            .withNewState().withNewWaiting().endWaiting().endState()
            .withNewLastState().withNewTerminated().endTerminated().endLastState()
            .build();

        try (var svc = resume(pod(crashing))) {
            assertThat(svc.getOutputStream().getLastTimestamp()).isEqualTo(FLOOR);
        }

        assertThat(lines).containsExactly(FIRST_OUTPUT);
    }

    @Test
    void readsAgainFromTheStartWhenOneReadFails() throws Exception {
        expectLog("main", 200, "2026-09-15T10:00:00Z " + FIRST_OUTPUT + "\n2026-09-15T10:00:05Z position\n");
        expectLog("sidecar", 403, "forbidden");

        try (var svc = resume(pod(running("main"), running("sidecar")))) {
            assertThat(svc.getOutputStream().getLastTimestamp()).isNull();
        }

        assertThat(lines).containsExactly(FIRST_OUTPUT);
        verify(logger).warn(contains("reading it again from its start"), eq("p"), anyString());
    }

    @Test
    void readsAgainFromTheStartWithoutLoggingOldLinesWhenNoContainerReachesThePosition() throws Exception {
        expectLog("main", 200, "2026-09-15T10:00:00Z old\n");
        expectLog("sidecar", 200, "");

        try (var svc = resume(pod(running("main"), running("sidecar")))) {
            assertThat(svc.getOutputStream().getLastTimestamp()).isNull();
            svc.getOutputStream().write("2026-09-15T10:00:00Z old\n2026-09-15T10:00:07Z new\n".getBytes());
        }

        assertThat(lines).containsExactly("new");
        verify(logger).warn(contains("reading it again from its start"), eq("p"), contains("no container log reaches"));
    }

    private void expectLog(String container, int code, String body) {
        server.expect().get().withPath("/api/v1/namespaces/default/pods/p/log?pretty=false&container=" + container + "&timestamps=true")
            .andReturn(code, body).once();
    }

    private static ContainerStatus running(String name) {
        return new ContainerStatusBuilder().withName(name).withNewState().withNewRunning().endRunning().endState().build();
    }

    // A null status stands for a container the kubelet has not reported yet.
    private static Pod pod(ContainerStatus... statuses) {
        var builder = new PodBuilder()
            .withNewMetadata().withNamespace("default").withName("p").endMetadata()
            .withNewSpec().endSpec()
            .withNewStatus().endStatus();
        for (var status : statuses) {
            var name = status == null ? "unreported" : status.getName();
            builder.editSpec().addNewContainer().withName(name).endContainer().endSpec();
            if (status != null) {
                builder.editStatus().addToContainerStatuses(status).endStatus();
            }
        }
        return builder.build();
    }

    private PodLogService resume(Pod pod) {
        var consumer = new AbstractLogConsumer() {
            @Override
            public void accept(String line, Boolean isStdErr) {
                lines.add(line);
            }

            @Override
            public void accept(String line, Boolean isStdErr, Instant instant) {
                this.accept(line, isStdErr);
            }
        };
        var runContext = mock(RunContext.class);
        when(runContext.logger()).thenReturn(logger);
        var svc = new PodLogService();
        svc.setLogConsumer(consumer);
        svc.resumeAfter(client, pod, FLOOR, runContext);
        return svc;
    }
}
