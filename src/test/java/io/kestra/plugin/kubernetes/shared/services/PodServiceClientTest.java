package io.kestra.plugin.kubernetes.shared.services;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.plugin.kubernetes.shared.TestRunContexts;
import io.kestra.plugin.kubernetes.shared.models.Connection;

import io.fabric8.kubernetes.client.ConfigBuilder;

import jakarta.inject.Inject;

import static org.assertj.core.api.Assertions.assertThat;

// fabric8 counts the whole input file transfer against uploadRequestTimeout, so any finite value caps file size (kestra#8142)
@KestraTest
class PodServiceClientTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void connectionClientShouldNotCapUploadDuration() throws Exception {
        var connection = Connection.builder()
            .masterUrl(Property.ofValue("https://localhost:6443"))
            .build();

        try (var client = PodService.client(TestRunContexts.of(runContextFactory), connection)) {
            assertThat(client.getConfiguration().getUploadRequestTimeout()).isEqualTo(Integer.MAX_VALUE);
        }
    }

    @Test
    void configClientShouldNotCapUploadDuration() {
        var config = new ConfigBuilder().withMasterUrl("https://localhost:6443").build();

        try (var client = PodService.client(config)) {
            assertThat(client.getConfiguration().getUploadRequestTimeout()).isEqualTo(Integer.MAX_VALUE);
        }
    }
}
