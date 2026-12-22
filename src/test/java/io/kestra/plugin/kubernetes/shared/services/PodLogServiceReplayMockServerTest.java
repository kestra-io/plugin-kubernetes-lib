package io.kestra.plugin.kubernetes.shared.services;

import java.time.Instant;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.Test;
import org.slf4j.Logger;

import io.kestra.core.models.tasks.runners.AbstractLogConsumer;
import io.kestra.core.runners.RunContext;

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
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

// Exercises the real fabric8 log stream, which mocked DSL interfaces cannot vouch for.
@EnableKubernetesMockClient
class PodLogServiceReplayMockServerTest {
    private static final Instant FLOOR = Instant.parse("2026-09-15T10:00:02Z");
    private static final String LOG_PATH = "/api/v1/namespaces/default/pods/p/log?pretty=false&container=main&timestamps=true";

    KubernetesMockServer server;
    KubernetesClient client;

    private final Pod pod = new PodBuilder().withNewMetadata().withNamespace("default").withName("p").endMetadata().build();

    @Test
    void readsTheLogFromItsStart() throws Exception {
        server.expect().get().withPath(LOG_PATH).andReturn(200, "2026-09-15T10:00:00Z ::{\"outputs\":{\"a\":1}}::\n2026-09-15T10:00:02Z position\n").once();
        var lines = new CopyOnWriteArrayList<String>();

        try (var svc = resume(lines, mock(Logger.class))) {
            assertThat(svc.getOutputStream().getLastTimestamp()).isEqualTo(FLOOR);
        }

        assertThat(lines).containsExactly("::{\"outputs\":{\"a\":1}}::");
    }

    @Test
    void readsAgainFromTheStartWhenTheServerRefuses() throws Exception {
        server.expect().get().withPath(LOG_PATH).andReturn(403, "forbidden").once();
        var lines = new CopyOnWriteArrayList<String>();
        var logger = mock(Logger.class);

        try (var svc = resume(lines, logger)) {
            assertThat(svc.getOutputStream().getLastTimestamp()).isNull();
        }

        assertThat(lines).isEmpty();
        verify(logger).warn(contains("reading it again from its start"), eq("p"), anyString());
    }

    private PodLogService resume(CopyOnWriteArrayList<String> lines, Logger logger) {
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
        svc.resumeAfter(client, pod, "main", FLOOR, runContext);
        return svc;
    }
}
