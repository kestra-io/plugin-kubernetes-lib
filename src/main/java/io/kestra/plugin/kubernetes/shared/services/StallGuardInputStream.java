package io.kestra.plugin.kubernetes.shared.services;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;

/**
 * Fails a read that receives nothing for {@code timeout}. The Vert.x backend has no read timeout once the response
 * headers are there, so a stalled kubelet connection would block the reader forever.
 */
final class StallGuardInputStream extends FilterInputStream {
    private final Duration timeout;
    private final Thread watchdog;
    // Guarded by this, never held while reading. Only the time spent blocked in a read counts, not what the caller does between two reads.
    private boolean reading;
    private long readingSince;
    private boolean stalled;

    StallGuardInputStream(InputStream in, Duration timeout) {
        super(in);
        this.timeout = timeout;
        this.watchdog = Thread.ofVirtual().name("k8s-log-stall-guard").start(this::watch);
    }

    @Override
    public int read() throws IOException {
        var single = new byte[1];
        return read(single, 0, 1) == -1 ? -1 : single[0] & 0xFF;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        synchronized (this) {
            reading = true;
            readingSince = System.nanoTime();
        }
        int count;
        try {
            count = super.read(b, off, len);
        } catch (IOException | RuntimeException e) {
            if (endRead()) {
                throw stalledException();
            }
            throw e;
        }
        // Closing the stream under a blocked read can also make it end normally.
        if (endRead()) {
            throw stalledException();
        }
        return count;
    }

    private synchronized boolean endRead() {
        reading = false;
        return stalled;
    }

    private IOException stalledException() {
        return new IOException("no data received for " + timeout);
    }

    private void watch() {
        try {
            while (true) {
                long remaining;
                synchronized (this) {
                    remaining = reading ? timeout.toNanos() - (System.nanoTime() - readingSince) : timeout.toNanos();
                    if (remaining <= 0) {
                        stalled = true;
                        break;
                    }
                }
                Thread.sleep(Duration.ofNanos(remaining));
            }
            in.close();
        } catch (InterruptedException e) {
            // closed by the reader
        } catch (IOException | RuntimeException e) {
            // the blocked read reports the stall
        }
    }

    @Override
    public void close() throws IOException {
        watchdog.interrupt();
        super.close();
    }
}
