package io.kestra.plugin.kubernetes.shared.services;

import java.util.ArrayList;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kestra.core.runners.AssetEmit;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.JacksonMapper;

/** Records assets that a previous attempt already emitted, so they are part of the lineage the task ends with. */
final class ReplayedAssets {
    private static final ObjectMapper MAPPER = JacksonMapper.ofJson(false);

    private ReplayedAssets() {
    }

    /**
     * Since Kestra 2.1 an emit is written to the backend at once, so emitting again would overwrite what another
     * execution wrote since. The emit is therefore sent empty and filled afterwards: the emitter keeps the instance, and
     * the worker reads its content when the task ends. Before 2.1 nothing is written until then, so nothing is lost.
     */
    static void record(RunContext runContext, JsonNode assets) {
        try {
            var emit = MAPPER.treeToValue(assets, AssetEmit.class);
            var inputs = new ArrayList<>(emit.inputs());
            var outputs = new ArrayList<>(emit.outputs());
            emit.inputs().clear();
            emit.outputs().clear();
            runContext.assets().emit(emit);
            emit.inputs().addAll(inputs);
            emit.outputs().addAll(outputs);
        } catch (Exception e) {
            // Includes the open source emitter, which does not support assets.
            runContext.logger().debug("Unable to record the assets emitted before the task was resumed", e);
        }
    }
}
