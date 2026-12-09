package io.kestra.plugin.kubernetes.shared.models;

import java.net.Proxy;
import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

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

import jakarta.inject.Inject;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@KestraTest
@Isolated // tests mutate process-global kubernetes.* and fabric8 proxy system properties
class ConnectionTest {

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void testConcurrencyPropertiesApplied() throws Exception {
        var connection = Connection.builder()
            .maxConcurrentRequests(Property.ofValue(16))
            .maxConcurrentRequestsPerHost(Property.ofValue(2))
            .watchReconnectInterval(Property.ofValue(Duration.ofSeconds(5)))
            .build();

        var config = connection.toConfig(runContext());

        assertThat(config.getMaxConcurrentRequests()).isEqualTo(16);
        assertThat(config.getMaxConcurrentRequestsPerHost()).isEqualTo(2);
        assertThat(config.getWatchReconnectInterval()).isEqualTo(5000);
    }

    @Test
    void testHttp2OptInAndKeepalive() throws Exception {
        var connection = Connection.builder()
            .enableHttp2(Property.ofValue(true))
            .websocketPingInterval(Property.ofValue(Duration.ofSeconds(30)))
            .build();

        var config = connection.toConfig(runContext());

        assertThat(config.isHttp2Disable()).isFalse();
        assertThat(config.getWebsocketPingInterval()).isEqualTo(30000L);
        assertThat(connection.useOkHttpBackend(runContext())).isTrue();
    }

    @Test
    void testHttp11AndVertxBackendByDefault() throws Exception {
        var connection = Connection.builder().build();

        assertThat(connection.toConfig(runContext()).isHttp2Disable()).isTrue();
        assertThat(connection.useOkHttpBackend(runContext())).isFalse();
    }

    @Test
    void testInheritClusterConfigSeedsUnsetFieldsFromAutoConfig() throws Exception {
        // inheritClusterConfig=true seeds unset fields from ambient auto-config; false (default) starts
        // blank, the prior behavior (non-breaking). kube config + service account loading are disabled
        // so only the sys-prop master URL feeds auto-config (deterministic on any machine); masterUrl
        // is nulled so the seeded value shows through.
        System.setProperty("kubernetes.auth.tryKubeConfig", "false");
        System.setProperty("kubernetes.auth.tryServiceAccount", "false");
        System.setProperty("kubernetes.master", "https://seed-from-autoconfig:6443");
        try {
            var connection = Connection.builder()
                .masterUrl(null)
                .enableHttp2(Property.ofValue(true))
                .build();

            assertThat(connection.toConfig(runContext(), true).getMasterUrl()).contains("seed-from-autoconfig:6443");
            assertThat(connection.toConfig(runContext(), false).getMasterUrl()).doesNotContain("seed-from-autoconfig");
        } finally {
            System.clearProperty("kubernetes.master");
            System.clearProperty("kubernetes.auth.tryKubeConfig");
            System.clearProperty("kubernetes.auth.tryServiceAccount");
        }
    }

    @Test
    void testConcurrencyDefaultsPreservedWhenUnset() throws Exception {
        var connection = Connection.builder().build();

        var config = connection.toConfig(runContext());

        assertThat(config.getMaxConcurrentRequests()).isEqualTo(64);
        assertThat(config.getMaxConcurrentRequestsPerHost()).isEqualTo(5);
        assertThat(config.getWatchReconnectInterval()).isEqualTo(1000);
    }

    private static Connection withProxy(ProxyConfiguration proxy) {
        return Connection.builder().proxy(proxy).build();
    }

    private static ProxyConfiguration.ProxyConfigurationBuilder httpProxy() {
        return ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("proxy.example.com"))
            .port(Property.ofValue(3128));
    }

    @Test
    void testHttpProxyWithCredentials() throws Exception {
        var config = withProxy(httpProxy().username(Property.ofValue("u")).password(Property.ofValue("p")).build()).toConfig(runContext());

        assertThat(config.getHttpProxy()).isEqualTo("http://proxy.example.com:3128");
        assertThat(config.getHttpsProxy()).isEqualTo("http://proxy.example.com:3128");
        assertThat(config.getProxyUsername()).isEqualTo("u");
        assertThat(config.getProxyPassword()).isEqualTo("p");
        assertThat(config.getHttpProxy()).doesNotContain("p@");
    }

    @Test
    void testSocksProxy() throws Exception {
        var config = withProxy(httpProxy().type(Property.ofValue(Proxy.Type.SOCKS)).build()).toConfig(runContext());

        assertThat(config.getHttpProxy()).isEqualTo("socks5://proxy.example.com:3128");
        assertThat(config.getHttpsProxy()).isEqualTo("socks5://proxy.example.com:3128");
        assertThat(config.getProxyUsername()).isNull();
    }

    @Test
    void testProxyUsernameWithoutPasswordUsesEmptyPassword() throws Exception {
        var config = withProxy(httpProxy().username(Property.ofValue("u")).build()).toConfig(runContext());

        assertThat(config.getProxyUsername()).isEqualTo("u");
        assertThat(config.getProxyPassword()).isEmpty();
    }

    @Test
    void testDirectProxyMeansNoProxy() throws Exception {
        var config = withProxy(ProxyConfiguration.builder().build()).toConfig(runContext());

        assertThat(config.getHttpProxy()).isNull();
        assertThat(config.getHttpsProxy()).isNull();
        assertThat(config.getProxyUsername()).isNull();
    }

    @Test
    void testProxyRequiresAddressAndPort() {
        var noPort = withProxy(ProxyConfiguration.builder().type(Property.ofValue(Proxy.Type.HTTP)).address(Property.ofValue("h")).build());
        assertThatThrownBy(() -> noPort.toConfig(runContext())).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("address");

        var noAddress = withProxy(ProxyConfiguration.builder().type(Property.ofValue(Proxy.Type.HTTP)).port(Property.ofValue(1)).build());
        assertThatThrownBy(() -> noAddress.toConfig(runContext())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testProxyAddressWithSchemeRejected() {
        var connection = withProxy(httpProxy().address(Property.ofValue("http://proxy.example.com")).build());
        assertThatThrownBy(() -> connection.toConfig(runContext())).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("scheme");
    }

    @Test
    void testProxyAddressWithCredentialsOrPathRejectedWithoutEchoing() {
        for (var address : List.of("user:s3cret@proxy.example.com", "proxy.example.com/path")) {
            var connection = withProxy(httpProxy().address(Property.ofValue(address)).build());
            assertThatThrownBy(() -> connection.toConfig(runContext()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageNotContaining("s3cret")
                .hasMessageNotContaining(address);
        }
    }

    @Test
    void testProxyIpv6LiteralIsBracketed() throws Exception {
        var config = withProxy(httpProxy().address(Property.ofValue("::1")).build()).toConfig(runContext());
        assertThat(config.getHttpProxy()).isEqualTo("http://[::1]:3128");

        var already = withProxy(httpProxy().address(Property.ofValue("[::1]")).build()).toConfig(runContext());
        assertThat(already.getHttpProxy()).isEqualTo("http://[::1]:3128");
    }

    @Test
    void testProxyPortOutOfRangeRejected() {
        for (var port : List.of(0, -1, 65536)) {
            var connection = withProxy(httpProxy().port(Property.ofValue(port)).build());
            assertThatThrownBy(() -> connection.toConfig(runContext()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("port");
        }
    }

    @Test
    void testProxyAddressWithPortRejected() {
        var connection = withProxy(httpProxy().address(Property.ofValue("proxy.example.com:3128")).build());

        assertThatThrownBy(() -> connection.toConfig(runContext()))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("`port`")
            .hasMessageNotContaining("proxy.example.com");
    }

    @Test
    void testProxyPasswordWithoutUsernameSetsNoCredentials() throws Exception {
        var config = withProxy(httpProxy().password(Property.ofValue("p")).build()).toConfig(runContext());

        assertThat(config.getHttpProxy()).isEqualTo("http://proxy.example.com:3128");
        assertThat(config.getProxyUsername()).isNull();
        assertThat(config.getProxyPassword()).isNull();
    }

    @Test
    void testDirectProxyWithAddressSetsNoProxy() throws Exception {
        var config = withProxy(httpProxy().type(Property.ofValue(Proxy.Type.DIRECT)).build()).toConfig(runContext());

        assertThat(config.getHttpProxy()).isNull();
        assertThat(config.getHttpsProxy()).isNull();
    }

    @Test
    void testSocksProxyWithCredentialsOnOkHttpBackend() throws Exception {
        var config = withProxy(httpProxy().type(Property.ofValue(Proxy.Type.SOCKS)).username(Property.ofValue("u")).password(Property.ofValue("p")).build())
            .toConfig(runContext(), true);

        assertThat(config.getHttpProxy()).isEqualTo("socks5://proxy.example.com:3128");
        assertThat(config.getProxyUsername()).isEqualTo("u");
        assertThat(config.getProxyPassword()).isEqualTo("p");
    }

    private void withAmbientProxy(ThrowingRunnable body) throws Exception {
        System.setProperty("kubernetes.auth.tryKubeConfig", "false");
        System.setProperty("kubernetes.auth.tryServiceAccount", "false");
        System.setProperty("https.proxy", "http://ambient:8080");
        System.setProperty("no.proxy", "localhost");
        System.setProperty("proxy.username", "ambient-user");
        System.setProperty("proxy.password", "ambient-pass");
        try {
            body.run();
        } finally {
            for (var k : List.of("kubernetes.auth.tryKubeConfig", "kubernetes.auth.tryServiceAccount", "https.proxy",
                "no.proxy", "proxy.username", "proxy.password")) {
                System.clearProperty(k);
            }
        }
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    @Test
    void testAmbientProxyInheritedWithoutProxyProperty() throws Exception {
        withAmbientProxy(() -> {
            var config = Connection.builder().build().toConfig(runContext(), true);
            assertThat(config.getHttpsProxy()).isEqualTo("http://ambient:8080");
        });
    }

    @Test
    void testDirectProxyClearsAmbientProxy() throws Exception {
        withAmbientProxy(() -> {
            var config = withProxy(ProxyConfiguration.builder().build()).toConfig(runContext(), true);
            assertThat(config.getHttpProxy()).isNull();
            assertThat(config.getHttpsProxy()).isNull();
            assertThat(config.getProxyUsername()).isNull();
            assertThat(config.getProxyPassword()).isNull();
            assertThat(config.getNoProxy()).isNullOrEmpty();
        });
    }

    @Test
    void testExplicitProxyOverridesAmbientProxy() throws Exception {
        withAmbientProxy(() -> {
            var config = withProxy(httpProxy().build()).toConfig(runContext(), true);
            assertThat(config.getHttpsProxy()).isEqualTo("http://proxy.example.com:3128");
            assertThat(config.getHttpProxy()).isEqualTo("http://proxy.example.com:3128");
            assertThat(config.getProxyUsername()).isNull();
            assertThat(config.getProxyPassword()).isNull();
            assertThat(config.getNoProxy()).isNullOrEmpty();
        });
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
        var taskRunId = IdUtils.create();
        var taskRun = TaskRun.builder()
            .id(taskRunId)
            .taskId("test-task")
            .flowId("test-flow")
            .namespace("test-ns")
            .executionId("test-execution")
            .state(new State().withState(State.Type.RUNNING))
            .build();
        var flow = Flow.builder()
            .id("test-flow")
            .namespace("test-ns")
            .revision(1)
            .tasks(List.of(task))
            .build();
        var execution = Execution.builder()
            .flowId("test-flow")
            .namespace("test-ns")
            .id("test-execution")
            .taskRunList(List.of(taskRun))
            .state(new State().withState(State.Type.RUNNING))
            .build();
        return runContextFactory.of(flow, task, execution, taskRun);
    }
}
