package io.kestra.plugin.kubernetes.shared.services;

import java.io.ByteArrayInputStream;
import java.time.Duration;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class StallGuardInputStreamTest {
    // Passing the lines on is rate limited, so a long log can keep the reader away from the stream for a while.
    @Test
    void doesNotCountTheTimeBetweenTwoReads() throws Exception {
        try (var stream = new StallGuardInputStream(new ByteArrayInputStream(new byte[] { 'a', (byte) 0xFF }), Duration.ofMillis(100))) {
            assertThat(stream.read()).isEqualTo('a');
            Thread.sleep(400);
            assertThat(stream.read()).isEqualTo(0xFF);
            assertThat(stream.read()).isEqualTo(-1);
        }
    }
}
