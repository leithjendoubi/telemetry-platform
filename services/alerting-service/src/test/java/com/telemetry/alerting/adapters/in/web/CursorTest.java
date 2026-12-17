package com.telemetry.alerting.adapters.in.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.telemetry.alerting.domain.InvalidCommandException;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class CursorTest {

    @Test
    void roundTripAndRejectsGarbage() {
        Cursor c = new Cursor(Instant.parse("2026-12-17T10:00:00.123Z"), UUID.randomUUID());
        assertThat(Cursor.decode(c.encode())).isEqualTo(c);
        assertThatThrownBy(() -> Cursor.decode("abc")).isInstanceOf(InvalidCommandException.class);
        assertThatThrownBy(() -> Cursor.decode("!!!")).isInstanceOf(InvalidCommandException.class);
    }
}
