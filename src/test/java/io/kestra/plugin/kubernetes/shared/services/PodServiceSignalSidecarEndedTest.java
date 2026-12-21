package io.kestra.plugin.kubernetes.shared.services;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;
import org.slf4j.Logger;

import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.WorkingDir;

import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.PodList;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.fabric8.kubernetes.client.dsl.ContainerResource;
import io.fabric8.kubernetes.client.dsl.CopyOrReadable;
import io.fabric8.kubernetes.client.dsl.MixedOperation;
import io.fabric8.kubernetes.client.dsl.NonNamespaceOperation;
import io.fabric8.kubernetes.client.dsl.PodResource;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

class PodServiceSignalSidecarEndedTest {
    private static Pod pod(String... containers) {
        var spec = new PodBuilder()
            .withNewMetadata().withName("pod").withNamespace("ns").endMetadata()
            .withNewSpec();
        for (var name : containers) {
            spec.addNewContainer().withName(name).endContainer();
        }
        return spec.endSpec().build();
    }

    private static RunContext runContext(Path root) throws IOException {
        var runContext = Mockito.mock(RunContext.class);
        var workingDir = Mockito.mock(WorkingDir.class);
        Mockito.when(runContext.workingDir()).thenReturn(workingDir);
        Mockito.when(workingDir.path()).thenReturn(root);
        Files.createDirectories(root.resolve("working-dir"));
        return runContext;
    }

    private static KubernetesClient clientReturning(PodResource podResource) {
        var client = Mockito.mock(KubernetesClient.class);
        MixedOperation<Pod, PodList, PodResource> pods = Mockito.mock();
        NonNamespaceOperation<Pod, PodList, PodResource> namespaced = Mockito.mock();
        Mockito.when(client.pods()).thenReturn(pods);
        Mockito.when(pods.inNamespace("ns")).thenReturn(namespaced);
        Mockito.when(namespaced.withName("pod")).thenReturn(podResource);
        return client;
    }

    @Test
    void shouldNotExecWhenThereIsNoSidecar(@TempDir Path root) throws Exception {
        var podResource = Mockito.mock(PodResource.class);

        var signaled = PodService.signalSidecarEnded(runContext(root), clientReturning(podResource), pod("main"), Mockito.mock(Logger.class));

        assertThat(signaled, is(false));
        Mockito.verify(podResource, Mockito.never()).inContainer(Mockito.anyString());
    }

    @Test
    void shouldReturnFalseOnNullPodOrSpec(@TempDir Path root) throws Exception {
        var runContext = runContext(root);
        var client = Mockito.mock(KubernetesClient.class);
        var logger = Mockito.mock(Logger.class);

        assertThat(PodService.signalSidecarEnded(runContext, client, null, logger), is(false));
        assertThat(PodService.signalSidecarEnded(runContext, client, new PodBuilder().build(), logger), is(false));
        Mockito.verifyNoInteractions(client);
    }

    @Test
    void shouldSwallowUploadFailure(@TempDir Path root) throws Exception {
        var podResource = Mockito.mock(PodResource.class);
        Mockito.when(podResource.inContainer("out-files")).thenThrow(new KubernetesClientException("pod gone", 404, null));

        var signaled = PodService.signalSidecarEnded(runContext(root), clientReturning(podResource), pod("main", "out-files"), Mockito.mock(Logger.class));

        assertThat(signaled, is(false));
        Mockito.verify(podResource).inContainer("out-files");
    }

    @Test
    void shouldUploadEndedMarkerToSidecar(@TempDir Path root) throws Exception {
        var podResource = Mockito.mock(PodResource.class);
        var container = Mockito.mock(ContainerResource.class);
        var fileUploader = Mockito.mock(CopyOrReadable.class);
        Mockito.when(podResource.inContainer("out-files")).thenReturn(container);
        Mockito.when(container.withReadyWaitTimeout(0)).thenReturn(container);
        Mockito.when(container.file("/kestra/ended")).thenReturn(fileUploader);
        Mockito.when(fileUploader.upload(Mockito.any(Path.class))).thenReturn(true);

        var signaled = PodService.signalSidecarEnded(runContext(root), clientReturning(podResource), pod("main", "out-files"), Mockito.mock(Logger.class));

        assertThat(signaled, is(true));
        Mockito.verify(container).file("/kestra/ended");
        Mockito.verify(fileUploader).upload(Mockito.any(Path.class));
    }
}
