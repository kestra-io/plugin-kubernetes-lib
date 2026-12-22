package io.kestra.plugin.kubernetes.shared.services;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.slf4j.Logger;

import io.kestra.core.models.assets.Asset;
import io.kestra.core.models.assets.AssetIdentifier;
import io.kestra.core.models.tasks.runners.AbstractLogConsumer;
import io.kestra.core.runners.AssetEmit;
import io.kestra.core.runners.AssetEmitter;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.JacksonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class ReplayedAssetsTest {
    private static final String ASSETS = "{\"inputs\":[{\"id\":\"source\"}],\"outputs\":[{\"id\":\"table\",\"type\":\"TABLE\"}]}";

    /** Writes each emit at once, like the emitter of Kestra EE since 2.1, and keeps it for the end of the task, like all of them. */
    private static final class PublishingEmitter implements AssetEmitter {
        private final List<String> published = new ArrayList<>();
        private final List<AssetEmit> emits = new ArrayList<>();

        @Override
        public void emit(AssetEmit assetEmit) {
            emits.add(assetEmit);
            assetEmit.inputs().stream().map(AssetIdentifier::id).forEach(published::add);
            assetEmit.outputs().stream().map(Asset::getId).forEach(published::add);
        }

        @Override
        public List<AssetEmit> emitted() {
            return emits;
        }
    }

    @Test
    void recordsTheAssetsForTheEndOfTheTaskWithoutPublishingThemAgain() throws Exception {
        var emitter = new PublishingEmitter();

        ReplayedAssets.record(runContext(emitter), JacksonMapper.ofJson(false).readTree(ASSETS));

        assertThat(emitter.published).isEmpty();
        assertThat(emitter.emitted()).singleElement().satisfies(emit -> {
            assertThat(emit.inputs()).extracting(AssetIdentifier::id).containsExactly("source");
            assertThat(emit.outputs()).extracting(Asset::getId).containsExactly("table");
        });
    }

    @Test
    void acceptsAssetsWithOnlyOneSide() throws Exception {
        var emitter = new PublishingEmitter();

        ReplayedAssets.record(runContext(emitter), JacksonMapper.ofJson(false).readTree("{\"outputs\":[{\"id\":\"table\",\"type\":\"TABLE\"}]}"));

        assertThat(emitter.emitted()).singleElement().satisfies(emit -> assertThat(emit.outputs()).hasSize(1));
    }

    @Test
    void ignoresAnEmitterThatDoesNotSupportAssets() throws Exception {
        var runContext = mock(RunContext.class);
        when(runContext.logger()).thenReturn(mock(Logger.class));
        when(runContext.assets()).thenThrow(new UnsupportedOperationException());

        assertThatCode(() -> ReplayedAssets.record(runContext, JacksonMapper.ofJson(false).readTree(ASSETS))).doesNotThrowAnyException();
    }

    // Read again from the start after a failed replay, then overlapped by the final fetch.
    @Test
    void recordsTheAssetsOfALineOnlyOnceAndNeverPassesThemOn() throws Exception {
        var emitter = new PublishingEmitter();
        var runContext = runContext(emitter);
        var consumer = mock(AbstractLogConsumer.class);
        var line = ("2026-09-15T10:00:00Z ::{\"outputs\":{\"a\":1},\"assets\":" + ASSETS + "}::\n").getBytes(StandardCharsets.UTF_8);

        try (var stream = new LoggingOutputStream(consumer)) {
            stream.resumeAfter(Instant.parse("2026-09-15T10:00:02Z"), assets -> ReplayedAssets.record(runContext, assets));
            stream.readAgainFromStart();
            stream.write(line);
            stream.write(line);
        }

        verify(consumer).accept("::{\"outputs\":{\"a\":1}}::", false);
        verifyNoMoreInteractions(consumer);
        assertThat(emitter.published).isEmpty();
        assertThat(emitter.emitted()).hasSize(1);
    }

    private static RunContext runContext(AssetEmitter emitter) throws Exception {
        var runContext = mock(RunContext.class);
        when(runContext.logger()).thenReturn(mock(Logger.class));
        when(runContext.assets()).thenReturn(emitter);
        return runContext;
    }
}
