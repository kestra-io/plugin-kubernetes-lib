package io.kestra.plugin.kubernetes.shared.services;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;

import io.kestra.core.models.tasks.runners.AbstractLogConsumer;
import io.kestra.core.runners.RunContext;

import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.client.ConfigBuilder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

// A raw server, as the stall only shows with the real HTTP backends: response headers and a line, then silence.
class PodLogServiceReplayStallTest {
    private static final String FRAME = "::{\"outputs\":{\"a\":1}}::";

    @Test
    @Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void vertxReadsAgainFromTheStartWhenTheLogStalls() throws Exception {
        stalledLog(false);
    }

    @Test
    @Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void okHttpReadsAgainFromTheStartWhenTheLogStalls() throws Exception {
        stalledLog(true);
    }

    private static void stalledLog(boolean useOkHttpBackend) throws Exception {
        var lines = new CopyOnWriteArrayList<String>();
        var logger = mock(Logger.class);
        var runContext = mock(RunContext.class);
        when(runContext.logger()).thenReturn(logger);
        var pod = new PodBuilder().withNewMetadata().withNamespace("default").withName("p").endMetadata().build();
        var sockets = new CopyOnWriteArrayList<Socket>();

        try (var server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            Thread.ofVirtual().start(() -> serve(server, sockets));
            var config = new ConfigBuilder().withMasterUrl("http://127.0.0.1:" + server.getLocalPort()).build();

            try (var client = ClientService.of(config, useOkHttpBackend); var svc = new PodLogService()) {
                svc.setLogConsumer(new AbstractLogConsumer() {
                    @Override
                    public void accept(String line, Boolean isStdErr) {
                        lines.add(line);
                    }

                    @Override
                    public void accept(String line, Boolean isStdErr, Instant instant) {
                        this.accept(line, isStdErr);
                    }
                });
                svc.setReplayStallTimeout(Duration.ofSeconds(1));

                svc.resumeAfter(client, pod, "main", Instant.parse("2026-09-15T10:00:02Z"), runContext);

                assertThat(svc.getOutputStream().getLastTimestamp()).isNull();
            }
        } finally {
            for (var socket : sockets) {
                socket.close();
            }
        }

        assertThat(lines).isEqualTo(List.of(FRAME));
        verify(logger).warn(contains("reading it again from its start"), eq("p"), contains("no data received for PT1S"));
    }

    private static void serve(ServerSocket server, List<Socket> sockets) {
        try {
            while (true) {
                var socket = server.accept();
                sockets.add(socket);
                socket.getInputStream().read(new byte[8192]);
                var line = "2026-09-15T10:00:00Z " + FRAME + "\n";
                socket.getOutputStream().write(
                    ("HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\n\r\n%x\r\n%s\r\n".formatted(line.length(), line)).getBytes(StandardCharsets.UTF_8)
                );
                socket.getOutputStream().flush();
            }
        } catch (IOException e) {
            // server closed
        }
    }
}
