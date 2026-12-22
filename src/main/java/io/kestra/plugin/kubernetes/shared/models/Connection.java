package io.kestra.plugin.kubernetes.shared.models;

import java.net.Proxy;
import java.time.Duration;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;

import io.fabric8.kubernetes.client.Config;
import io.fabric8.kubernetes.client.ConfigBuilder;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Builder;
import lombok.Getter;

@Builder
@Getter
public class Connection {
    @Schema(
        title = "Trust all certificates",
        description = "When true, skips TLS cert validation. Use only for testing."
    )
    @PluginProperty(group = "advanced")
    private final Property<Boolean> trustCerts;

    @Schema(
        title = "Disable hostname verification",
        description = "Disables TLS hostname checks. Avoid in production clusters."
    )
    @PluginProperty(group = "advanced")
    private final Property<Boolean> disableHostnameVerification;

    @Schema(
        title = "Kubernetes API URL",
        description = "API server endpoint. Default `https://kubernetes.default.svc`."
    )
    @Builder.Default
    @PluginProperty(group = "connection")
    private final Property<String> masterUrl = Property.ofValue("https://kubernetes.default.svc");

    @Schema(
        title = "API version",
        description = "API group version used by the client. Default v1."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private final Property<String> apiVersion = Property.ofValue("v1");

    @Schema(
        title = "Default namespace",
        description = "Namespace used when resources omit a namespace."
    )
    @PluginProperty(group = "connection")
    private final Property<String> namespace;

    @Schema(
        title = "CA certificate file",
        description = "Path to a PEM CA bundle."
    )
    @PluginProperty(group = "advanced")
    private final Property<String> caCertFile;

    @Schema(
        title = "CA certificate data",
        description = "Base64-encoded PEM CA bundle. Whitespace is stripped automatically."
    )
    @PluginProperty(group = "advanced")
    private final Property<String> caCertData;

    @Schema(
        title = "Client certificate file"
    )
    @PluginProperty(group = "advanced")
    private final Property<String> clientCertFile;

    @Schema(
        title = "Client certificate data",
        description = "Base64-encoded client cert. Whitespace is stripped automatically."
    )
    @PluginProperty(group = "advanced")
    private final Property<String> clientCertData;

    @Schema(
        title = "Client key file"
    )
    @PluginProperty(group = "advanced")
    private final Property<String> clientKeyFile;

    @Schema(
        title = "Client key data",
        description = "Base64-encoded client key. Whitespace is stripped automatically."
    )
    @PluginProperty(secret = true, group = "advanced")
    private final Property<String> clientKeyData;

    @Schema(
        title = "Client key algorithm",
        description = "Algorithm for the client key. Default RSA."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private final Property<String> clientKeyAlgo = Property.ofValue("RSA");

    @Schema(
        title = "Client key passphrase"
    )
    @PluginProperty(secret = true, group = "advanced")
    private final Property<String> clientKeyPassphrase;

    @Schema(
        title = "Truststore file"
    )
    @PluginProperty(group = "advanced")
    private final Property<String> trustStoreFile;

    @Schema(
        title = "Truststore passphrase"
    )
    @PluginProperty(secret = true, group = "advanced")
    private final Property<String> trustStorePassphrase;

    @Schema(
        title = "Keystore file"
    )
    @PluginProperty(group = "advanced")
    private final Property<String> keyStoreFile;

    @Schema(
        title = "Keystore passphrase"
    )
    @PluginProperty(secret = true, group = "advanced")
    private final Property<String> keyStorePassphrase;

    @Schema(
        title = "OAuth token"
    )
    @PluginProperty(secret = true, group = "connection")
    private final Property<String> oauthToken;

    @Schema(
        title = "OAuth token provider",
        description = """
            Dynamically refreshes the OAuth token used to authenticate with the Kubernetes API.
            Use this when authenticating via a cloud provider (e.g. GCP, AWS, Azure) whose tokens are
            short-lived (typically 1 hour). Without this, long-running tasks will fail with an unauthorized
            error once the initial token expires. The provider executes a Kestra task to fetch a fresh token
            each time the Kubernetes client needs to re-authenticate."""
    )
    @PluginProperty(secret = true, group = "connection")
    private final OAuthTokenProvider oauthTokenProvider;

    @Schema(
        title = "Username"
    )
    @PluginProperty(secret = true, group = "connection")
    private Property<String> username;

    @Schema(
        title = "Password"
    )
    @PluginProperty(secret = true, group = "connection")
    private Property<String> password;

    @Schema(
        title = "Proxy",
        description = """
            Proxy used for every call made to the Kubernetes API server, with optional Basic authentication.
            Set `type` to `HTTP` (or `SOCKS`) together with `address` and `port`; the default `type: DIRECT`
            means no proxy. An explicit proxy takes precedence over any ambient proxy configuration
            (`https.proxy`/`no.proxy`/`proxy.username`-style system properties, `HTTPS_PROXY`/`NO_PROXY`
            environment variables, kubeconfig `proxy-url`).
            Example:
            ```yaml
            proxy:
              type: HTTP
              address: proxy.example.com
              port: 3128
              username: proxy-user
              password: "{{ secret('PROXY_PASSWORD') }}"
            ```"""
    )
    @PluginProperty(group = "connection")
    private final ProxyConfiguration proxy;

    @Schema(
        title = "Max concurrent HTTP requests",
        description = """
            Caps total concurrent HTTP requests issued by this client. Lower this when running many
            concurrent tasks against a rate-limited API server (e.g. GKE). Fabric8 default: 64."""
    )
    @PluginProperty(group = "advanced")
    private final Property<Integer> maxConcurrentRequests;

    @Schema(
        title = "Max concurrent HTTP requests per host",
        description = "Caps concurrent HTTP requests to a single host (the API server). Fabric8 default: 5."
    )
    @PluginProperty(group = "advanced")
    private final Property<Integer> maxConcurrentRequestsPerHost;

    @Schema(
        title = "Watch reconnect interval",
        description = """
            Backoff between watch reconnect attempts. Increase to prevent reconnect storms under
            API server pressure. Fabric8 default: 1s."""
    )
    @PluginProperty(group = "advanced")
    private final Property<Duration> watchReconnectInterval;

    @Schema(
        title = "Enable HTTP/2",
        description = """
            Off by default (HTTP/1.1, the prior behavior). Enable to use HTTP/2, which keeps
            long-lived watch/log streams alive better through proxies like GKE konnectivity."""
    )
    @PluginProperty(group = "advanced")
    private final Property<Boolean> enableHttp2;

    @Schema(
        title = "WebSocket ping interval",
        description = """
            Keepalive ping on exec/log connections so idle streams aren't dropped by a proxy
            (e.g. GKE konnectivity). Only honored by the OkHttp backend. 0 disables."""
    )
    @PluginProperty(group = "advanced")
    private final Property<Duration> websocketPingInterval;

    public Config toConfig(RunContext runContext) throws IllegalVariableEvaluationException {
        return toConfig(runContext, false);
    }

    public Config toConfig(RunContext runContext, boolean inheritClusterConfig) throws IllegalVariableEvaluationException {
        // inheritClusterConfig seeds the base from ambient auto-config (system props / env / kubeconfig /
        // in-cluster SA) instead of blank, so explicit fields override while the rest stays resolved.
        ConfigBuilder builder = new ConfigBuilder(inheritClusterConfig ? Config.autoConfigure(null) : Config.empty());

        if (trustCerts != null) {
            boolean trustCertsValue = runContext.render(trustCerts).as(Boolean.class).orElseThrow();
            if (trustCertsValue) {
                runContext.logger().warn(
                    "TLS certificate validation is disabled (trustCerts=true) for this Kubernetes connection. " +
                        "This bypasses certificate trust checks and should never be used against production clusters."
                );
            }
            builder.withTrustCerts(trustCertsValue);
        }

        if (disableHostnameVerification != null) {
            boolean disableHostnameVerificationValue = runContext.render(disableHostnameVerification).as(Boolean.class).orElseThrow();
            if (disableHostnameVerificationValue) {
                runContext.logger().warn(
                    "TLS hostname verification is disabled (disableHostnameVerification=true) for this Kubernetes connection. " +
                        "This exposes the connection to man-in-the-middle attacks and should never be used against production clusters."
                );
            }
            builder.withDisableHostnameVerification(disableHostnameVerificationValue);
        }

        if (masterUrl != null) {
            builder.withMasterUrl(runContext.render(masterUrl).as(String.class).orElseThrow());
        }

        if (apiVersion != null) {
            builder.withApiVersion(runContext.render(apiVersion).as(String.class).orElseThrow());
        }

        if (namespace != null) {
            builder.withNamespace(runContext.render(namespace).as(String.class).orElseThrow());
        }

        if (caCertFile != null) {
            builder.withCaCertFile(runContext.render(caCertFile).as(String.class).orElseThrow());
        }

        if (caCertData != null) {
            builder.withCaCertData(normalizeBase64(runContext, caCertData));
        }

        if (clientCertFile != null) {
            builder.withClientCertFile(runContext.render(clientCertFile).as(String.class).orElseThrow());
        }

        if (oauthToken != null) {
            builder.withOauthToken(runContext.render(oauthToken).as(String.class).orElseThrow());
        }

        if (oauthTokenProvider != null) {
            builder.withOauthTokenProvider(oauthTokenProvider.withRunContext(runContext));
        }

        if (clientCertData != null) {
            builder.withClientCertData(normalizeBase64(runContext, clientCertData));
        }

        if (clientKeyFile != null) {
            builder.withClientKeyFile(runContext.render(clientKeyFile).as(String.class).orElseThrow());
        }

        if (clientKeyData != null) {
            builder.withClientKeyData(normalizeBase64(runContext, clientKeyData));
        }

        if (clientKeyAlgo != null) {
            builder.withClientKeyAlgo(runContext.render(clientKeyAlgo).as(String.class).orElseThrow());
        }

        if (clientKeyPassphrase != null) {
            builder.withClientKeyPassphrase(runContext.render(clientKeyPassphrase).as(String.class).orElseThrow());
        }

        if (trustStoreFile != null) {
            builder.withTrustStoreFile(runContext.render(trustStoreFile).as(String.class).orElseThrow());
        }

        if (trustStorePassphrase != null) {
            builder.withTrustStorePassphrase(runContext.render(trustStorePassphrase).as(String.class).orElseThrow());
        }

        if (keyStoreFile != null) {
            builder.withKeyStoreFile(runContext.render(keyStoreFile).as(String.class).orElseThrow());
        }

        if (keyStorePassphrase != null) {
            builder.withKeyStorePassphrase(runContext.render(keyStorePassphrase).as(String.class).orElseThrow());
        }

        if (username != null) {
            builder.withUsername(runContext.render(username).as(String.class).orElseThrow());
        }

        if (password != null) {
            builder.withPassword(runContext.render(password).as(String.class).orElseThrow());
        }

        if (maxConcurrentRequests != null) {
            builder.withMaxConcurrentRequests(runContext.render(maxConcurrentRequests).as(Integer.class).orElseThrow());
        }

        if (maxConcurrentRequestsPerHost != null) {
            builder.withMaxConcurrentRequestsPerHost(runContext.render(maxConcurrentRequestsPerHost).as(Integer.class).orElseThrow());
        }

        if (watchReconnectInterval != null) {
            builder.withWatchReconnectInterval((int) runContext.render(watchReconnectInterval).as(Duration.class).orElseThrow().toMillis());
        }

        // Default to HTTP/1.1 (previous behavior); HTTP/2 is opt-in.
        boolean http2 = enableHttp2 != null
            && runContext.render(enableHttp2).as(Boolean.class).orElse(false);
        builder.withHttp2Disable(!http2);

        if (websocketPingInterval != null) {
            builder.withWebsocketPingInterval(runContext.render(websocketPingInterval).as(Duration.class).orElseThrow().toMillis());
        }

        var config = builder.build();
        // Applied post-build: ConfigBuilder.build() skips empty values, so it can't clear ambient proxy or set an empty password.
        applyProxy(runContext, config);
        return config;
    }

    private void applyProxy(RunContext runContext, Config config) throws IllegalVariableEvaluationException {
        if (proxy == null) {
            return;
        }

        var rType = renderOrDefault(runContext, proxy.getType(), Proxy.Type.class, Proxy.Type.DIRECT);
        var rawAddress = renderOrDefault(runContext, proxy.getAddress(), String.class, null);
        var rAddress = rawAddress == null ? null : rawAddress.strip();
        var rPort = renderOrDefault(runContext, proxy.getPort(), Integer.class, null);
        var rUsername = renderOrDefault(runContext, proxy.getUsername(), String.class, null);
        var rPassword = renderOrDefault(runContext, proxy.getPassword(), String.class, null);

        // Explicit proxy config replaces all ambient fabric8 proxy settings so none leak to or bypass it.
        config.setHttpProxy(null);
        config.setHttpsProxy(null);
        config.setProxyUsername(null);
        config.setProxyPassword(null);
        config.setNoProxy(new String[0]);

        if (rType == Proxy.Type.DIRECT) {
            if (rAddress != null) {
                runContext.logger().warn("Kubernetes connection proxy address is set but proxy type is DIRECT, so the proxy is ignored. Set `type: HTTP` to use it.");
            }
            return;
        }

        if (rAddress == null || rAddress.isBlank() || rPort == null) {
            throw new IllegalArgumentException("Kubernetes connection proxy of type " + rType + " requires both `address` and `port`.");
        }
        // Messages below must not echo the address: it may contain credentials.
        if (rAddress.contains("://")) {
            throw new IllegalArgumentException("Kubernetes connection proxy `address` must be a host name or IP without a scheme; use `type` to select the protocol.");
        }
        if (rAddress.contains("@") || rAddress.contains("/")) {
            throw new IllegalArgumentException("Kubernetes connection proxy `address` must be a bare host name or IP, without credentials (`@`) or a path (`/`); use `username` and `password` for credentials.");
        }
        // Rejects host:port and [ipv6]:port; a bare IPv6 literal has several colons and no brackets.
        if (rAddress.chars().filter(c -> c == ':').count() == 1 || (rAddress.startsWith("[") && !rAddress.endsWith("]"))) {
            throw new IllegalArgumentException("Kubernetes connection proxy `address` must not contain a port; set it in `port`.");
        }
        if (rPort < 1 || rPort > 65535) {
            throw new IllegalArgumentException("Kubernetes connection proxy `port` must be between 1 and 65535.");
        }

        var host = rAddress.contains(":") && !rAddress.startsWith("[") ? "[" + rAddress + "]" : rAddress;
        var url = (rType == Proxy.Type.SOCKS ? "socks5" : "http") + "://" + host + ":" + rPort;
        config.setHttpProxy(url);
        config.setHttpsProxy(url);

        if (rUsername == null) {
            if (rPassword != null) {
                runContext.logger().warn("Kubernetes connection proxy password is set without a username, so it is ignored.");
            }
            return;
        }

        // fabric8 builds the Basic header as username + ":" + password, which would send "null" for a missing password.
        config.setProxyUsername(rUsername);
        config.setProxyPassword(rPassword == null ? "" : rPassword);

        if (rType == Proxy.Type.SOCKS && useOkHttpBackend(runContext)) {
            runContext.logger().warn("Kubernetes connection proxy credentials are ignored for SOCKS proxies on the OkHttp backend (enableHttp2 / websocketPingInterval); they only work on the default Vert.x backend.");
        }
    }

    /**
     * Whether this connection needs the OkHttp backend. True only when it opts into HTTP/2 or a
     * websocket keepalive ping — features the default Vert.x backend can't provide. Keeps Vert.x
     * (the prior behavior) for every connection that doesn't ask for these.
     */
    public boolean useOkHttpBackend(RunContext runContext) throws IllegalVariableEvaluationException {
        boolean http2 = enableHttp2 != null
            && runContext.render(enableHttp2).as(Boolean.class).orElse(false);
        return http2 || websocketPingInterval != null;
    }

    private static <T> T renderOrDefault(RunContext runContext, Property<T> prop, Class<T> clazz, T fallback) throws IllegalVariableEvaluationException {
        return prop == null ? fallback : runContext.render(prop).as(clazz).orElse(fallback);
    }

    private String normalizeBase64(RunContext runContext, Property<String> prop) throws IllegalVariableEvaluationException {
        return runContext.render(prop)
            .as(String.class)
            .map(s -> s.replaceAll("\\s", ""))
            .orElseThrow();
    }
}
