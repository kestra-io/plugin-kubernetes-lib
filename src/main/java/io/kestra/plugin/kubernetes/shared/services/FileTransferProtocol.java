package io.kestra.plugin.kubernetes.shared.services;

import java.util.List;

/**
 * Names, paths and commands of the file-transfer protocol between a task and the init/sidecar
 * containers that move its input and output files. Both plugin editions render pods from these
 * values, so they must stay stable.
 */
public final class FileTransferProtocol {
    private FileTransferProtocol() {
    }

    public static final String INIT_FILES_CONTAINER_NAME = "init-files";
    public static final String SIDECAR_FILES_CONTAINER_NAME = "out-files";
    public static final String FILES_VOLUME_NAME = "kestra-files";
    public static final String FILES_MOUNT_PATH = "/kestra";
    public static final String WORKING_DIR = FILES_MOUNT_PATH + "/working-dir";

    /** Uploaded to the init container once the input files are in place. */
    public static final String READY_MARKER = "ready";

    /** Uploaded to the sidecar once the task is done so it can exit. */
    public static final String ENDED_MARKER = "ended";

    /** Path of the marker file inside the file-transfer containers. */
    public static String markerPath(String marker) {
        return FILES_MOUNT_PATH + "/" + marker;
    }

    /**
     * Command that blocks a file-transfer container until the given marker file appears.
     *
     * @throws IllegalArgumentException if the marker is neither {@link #READY_MARKER} nor {@link #ENDED_MARKER}
     */
    public static List<String> waitForMarkerCommand(String marker) {
        if (!READY_MARKER.equals(marker) && !ENDED_MARKER.equals(marker)) {
            throw new IllegalArgumentException("Unknown file-transfer marker '" + marker + "', expected '" + READY_MARKER + "' or '" + ENDED_MARKER + "'");
        }

        var script = "echo 'waiting to be " + marker + "!'\n" +
            "while [ ! -f " + markerPath(marker) + " ]\n" +
            "do\n" +
            "  sleep 0.5\n" +
            (READY_MARKER.equals(marker) ? "echo '* still waiting!'\n" : "") +
            "done\n" +
            "echo '" + marker + " successfully'\n";

        return List.of("sh", "-c", script);
    }
}
