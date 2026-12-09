package io.kestra.plugin.kubernetes.shared.models;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.executions.Execution;
import io.kestra.core.models.executions.TaskRun;
import io.kestra.core.models.flows.Flow;
import io.kestra.core.models.flows.State;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.kubernetes.shared.services.ClientService;

import io.fabric8.kubernetes.api.model.PodListBuilder;
import io.fabric8.kubernetes.client.Config;
import io.fabric8.kubernetes.client.ConfigBuilder;
import io.fabric8.kubernetes.client.server.mock.KubernetesMockServer;
import jakarta.inject.Inject;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@KestraTest
class ConnectionProxyTest {
    private static final String USER = "proxy-user";
    private static final String PASSWORD = "s3cr3t-proxy-pass";

    @Inject
    private RunContextFactory runContextFactory;

    private KubernetesMockServer mockServer;
    private AuthProxy proxy;

    @BeforeEach
    void setUp() throws IOException {
        mockServer = new KubernetesMockServer(false);
        mockServer.init();
        mockServer.expect().get().withPath("/api/v1/namespaces/default/pods")
            .andReturn(200, new PodListBuilder().build()).always();
        proxy = new AuthProxy("Basic " + Base64.getEncoder().encodeToString((USER + ":" + PASSWORD).getBytes(StandardCharsets.UTF_8)));
    }

    @AfterEach
    void tearDown() {
        proxy.close();
        mockServer.destroy();
    }

    @Test
    void listsPodsThroughAuthenticatedProxyVertx() throws Exception {
        listsPodsThroughAuthenticatedProxy(false);
    }

    @Test
    void listsPodsThroughAuthenticatedProxyOkHttp() throws Exception {
        listsPodsThroughAuthenticatedProxy(true);
    }

    @Test
    void failsWithWrongProxyPasswordVertx() throws Exception {
        failsWithWrongProxyPasswordWithoutReachingServer(false);
    }

    @Test
    void failsWithWrongProxyPasswordOkHttp() throws Exception {
        failsWithWrongProxyPasswordWithoutReachingServer(true);
    }

    private void listsPodsThroughAuthenticatedProxy(boolean okHttp) throws Exception {
        var config = config(PASSWORD);

        try (var client = ClientService.of(config, okHttp)) {
            assertThat(client.pods().inNamespace("default").list().getItems()).isEmpty();
        }

        assertThat(proxy.authenticated.get()).isPositive();
        assertThat(proxy.forwarded.get()).isPositive();
    }

    private void failsWithWrongProxyPasswordWithoutReachingServer(boolean okHttp) throws Exception {
        var config = config("wrong-password-value");

        try (var client = ClientService.of(config, okHttp)) {
            assertThatThrownBy(() -> client.pods().inNamespace("default").list())
                .satisfies(e -> {
                    // Vert.x surfaces the 407, OkHttp gives up after repeated follow-ups; only assert credentials never leak.
                    var messages = new StringBuilder();
                    for (Throwable t = e; t != null; t = t.getCause()) {
                        messages.append(t.getMessage()).append('\n');
                    }
                    assertThat(messages.toString()).doesNotContain(PASSWORD).doesNotContain("wrong-password-value");
                });
        }

        assertThat(proxy.forwarded.get()).isZero();
    }

    private Config config(String password) throws Exception {
        var connection = Connection.builder()
            .masterUrl(Property.ofValue(mockServer.url("/")))
            .namespace(Property.ofValue("default"))
            .proxy(ProxyConfiguration.builder()
                .type(Property.ofValue(Proxy.Type.HTTP))
                .address(Property.ofValue("127.0.0.1"))
                .port(Property.ofValue(proxy.port()))
                .username(Property.ofValue(USER))
                .password(Property.ofValue(password))
                .build())
            .build();
        return new ConfigBuilder(connection.toConfig(runContext())).withRequestTimeout(10_000).withConnectionTimeout(10_000).build();
    }

    private RunContext runContext() {
        var task = new Task() {
            @Override
            public String getId() {
                return "test-task";
            }

            @Override
            public String getType() {
                return "Task";
            }
        };
        var taskRun = TaskRun.builder()
            .id(IdUtils.create())
            .taskId("test-task")
            .flowId("test-flow")
            .namespace("test-ns")
            .executionId("test-execution")
            .state(new State().withState(State.Type.RUNNING))
            .build();
        var flow = Flow.builder().id("test-flow").namespace("test-ns").revision(1).tasks(List.of(task)).build();
        var execution = Execution.builder()
            .flowId("test-flow")
            .namespace("test-ns")
            .id("test-execution")
            .taskRunList(List.of(taskRun))
            .state(new State().withState(State.Type.RUNNING))
            .build();
        return runContextFactory.of(flow, task, execution, taskRun);
    }

    /**
     * Minimal forward proxy: answers 407 until it sees the expected Proxy-Authorization, then either tunnels
     * (CONNECT) or forwards an absolute-form request to its target.
     */
    private static final class AuthProxy implements AutoCloseable {
        final AtomicInteger authenticated = new AtomicInteger();
        final AtomicInteger forwarded = new AtomicInteger();
        private final ServerSocket server;
        private final String expectedAuth;

        AuthProxy(String expectedAuth) throws IOException {
            this.expectedAuth = expectedAuth;
            this.server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
            var acceptor = new Thread(() -> {
                while (!server.isClosed()) {
                    try {
                        var socket = server.accept();
                        var t = new Thread(() -> handle(socket), "test-proxy-conn");
                        t.setDaemon(true);
                        t.start();
                    } catch (IOException e) {
                        return;
                    }
                }
            }, "test-proxy-acceptor");
            acceptor.setDaemon(true);
            acceptor.start();
        }

        int port() {
            return server.getLocalPort();
        }

        @Override
        public void close() {
            try {
                server.close();
            } catch (IOException ignored) {
                // best effort
            }
        }

        private void handle(Socket client) {
            try (client) {
                var in = client.getInputStream();
                var out = client.getOutputStream();
                while (true) {
                    var head = readHead(in);
                    if (head == null) {
                        return;
                    }
                    var lines = head.split("\r\n");
                    String auth = null;
                    var contentLength = 0;
                    for (var i = 1; i < lines.length; i++) {
                        var lower = lines[i].toLowerCase();
                        if (lower.startsWith("proxy-authorization:")) {
                            auth = lines[i].substring(lines[i].indexOf(':') + 1).trim();
                        } else if (lower.startsWith("content-length:")) {
                            contentLength = Integer.parseInt(lines[i].substring(lines[i].indexOf(':') + 1).trim());
                        }
                    }

                    if (!expectedAuth.equals(auth)) {
                        out.write("HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"test\"\r\nContent-Length: 0\r\n\r\n".getBytes(StandardCharsets.UTF_8));
                        out.flush();
                        continue;
                    }
                    authenticated.incrementAndGet();

                    var requestLine = lines[0].split(" ");
                    if ("CONNECT".equals(requestLine[0])) {
                        var hostPort = requestLine[1].split(":");
                        try (var target = new Socket(hostPort[0], Integer.parseInt(hostPort[1]))) {
                            forwarded.incrementAndGet();
                            out.write("HTTP/1.1 200 Connection Established\r\n\r\n".getBytes(StandardCharsets.UTF_8));
                            out.flush();
                            pipe(client, target);
                        }
                        return;
                    }

                    var uri = URI.create(requestLine[1]);
                    var path = uri.getRawPath() + (uri.getRawQuery() == null ? "" : "?" + uri.getRawQuery());
                    var forward = new StringBuilder(requestLine[0]).append(' ').append(path).append(' ').append(requestLine[2]).append("\r\n");
                    for (int i = 1; i < lines.length; i++) {
                        var lower = lines[i].toLowerCase();
                        if (!lower.startsWith("proxy-authorization:") && !lower.startsWith("proxy-connection:") && !lower.startsWith("connection:")) {
                            forward.append(lines[i]).append("\r\n");
                        }
                    }
                    forward.append("Connection: close\r\n\r\n");
                    try (var target = new Socket(uri.getHost(), uri.getPort() == -1 ? 80 : uri.getPort())) {
                        forwarded.incrementAndGet();
                        var targetOut = target.getOutputStream();
                        targetOut.write(forward.toString().getBytes(StandardCharsets.UTF_8));
                        targetOut.write(in.readNBytes(contentLength));
                        targetOut.flush();
                        target.getInputStream().transferTo(out);
                        out.flush();
                    }
                    return; // response was delimited by close, so the client connection ends too
                }
            } catch (IOException ignored) {
                // connection torn down by client or test shutdown
            }
        }

        private static String readHead(InputStream in) throws IOException {
            var buf = new ByteArrayOutputStream();
            int b;
            while ((b = in.read()) != -1) {
                buf.write(b);
                var size = buf.size();
                if (size >= 4) {
                    var bytes = buf.toByteArray();
                    if (bytes[size - 4] == '\r' && bytes[size - 3] == '\n' && bytes[size - 2] == '\r' && bytes[size - 1] == '\n') {
                        return new String(bytes, StandardCharsets.ISO_8859_1);
                    }
                }
            }
            return null;
        }

        private static void pipe(Socket a, Socket b) throws IOException {
            var t = new Thread(() -> copy(b, a));
            t.setDaemon(true);
            t.start();
            copy(a, b);
        }

        private static void copy(Socket from, Socket to) {
            try {
                OutputStream o = to.getOutputStream();
                from.getInputStream().transferTo(o);
                o.flush();
                to.shutdownOutput();
            } catch (IOException ignored) {
                // peer closed
            }
        }
    }
}
