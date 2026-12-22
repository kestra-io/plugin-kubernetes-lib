package io.kestra.plugin.kubernetes.shared.services;

import java.util.List;

import org.junit.jupiter.api.Test;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

class FileTransferProtocolTest {
    @Test
    void constantsAreStable() {
        assertThat(FileTransferProtocol.INIT_FILES_CONTAINER_NAME, is("init-files"));
        assertThat(FileTransferProtocol.SIDECAR_FILES_CONTAINER_NAME, is("out-files"));
        assertThat(FileTransferProtocol.FILES_VOLUME_NAME, is("kestra-files"));
        assertThat(FileTransferProtocol.FILES_MOUNT_PATH, is("/kestra"));
        assertThat(FileTransferProtocol.WORKING_DIR, is("/kestra/working-dir"));
        assertThat(FileTransferProtocol.READY_MARKER, is("ready"));
        assertThat(FileTransferProtocol.ENDED_MARKER, is("ended"));
    }

    @Test
    void markerPathIsStable() {
        assertThat(FileTransferProtocol.markerPath("ready"), is("/kestra/ready"));
        assertThat(FileTransferProtocol.markerPath("ended"), is("/kestra/ended"));
    }

    @Test
    void readyMarkerCommandIsStable() {
        assertThat(
            FileTransferProtocol.waitForMarkerCommand("ready"),
            is(List.of(
                "sh",
                "-c",
                "echo 'waiting to be ready!'\n" +
                    "while [ ! -f /kestra/ready ]\n" +
                    "do\n" +
                    "  sleep 0.5\n" +
                    "echo '* still waiting!'\n" +
                    "done\n" +
                    "echo 'ready successfully'\n"
            ))
        );
    }

    @Test
    void endedMarkerCommandIsStable() {
        assertThat(
            FileTransferProtocol.waitForMarkerCommand("ended"),
            is(List.of(
                "sh",
                "-c",
                "echo 'waiting to be ended!'\n" +
                    "while [ ! -f /kestra/ended ]\n" +
                    "do\n" +
                    "  sleep 0.5\n" +
                    "done\n" +
                    "echo 'ended successfully'\n"
            ))
        );
    }

    @Test
    void unknownMarkerIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> FileTransferProtocol.waitForMarkerCommand("other"));
        assertThrows(IllegalArgumentException.class, () -> FileTransferProtocol.waitForMarkerCommand(null));
    }
}
