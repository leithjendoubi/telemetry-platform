package com.telemetry.alerting.adapters.out.webhook;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class WebhookSenderTest {

    @Test
    void backoffDoublesFrom1SecondUpTo5Minutes() {
        assertThat(WebhookSender.backoff(1)).isEqualTo(Duration.ofSeconds(1));
        assertThat(WebhookSender.backoff(2)).isEqualTo(Duration.ofSeconds(2));
        assertThat(WebhookSender.backoff(5)).isEqualTo(Duration.ofSeconds(16));
        assertThat(WebhookSender.backoff(9)).isEqualTo(Duration.ofMinutes(4).plusSeconds(16));
        assertThat(WebhookSender.backoff(10)).isEqualTo(Duration.ofMinutes(5));
        assertThat(WebhookSender.backoff(60)).isEqualTo(Duration.ofMinutes(5));
    }
}
