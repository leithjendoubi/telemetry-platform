package com.telemetry.analytics.query;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.telemetry.analytics.query.Queries.AnomalyEvent;
import com.telemetry.analytics.query.Queries.Position;
import com.telemetry.analytics.query.Queries.ServiceHealth;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.web.ErrorResponseException;

/** Pure parts of the query API: cursors and the fleet health rule. */
class QueryControllerTest {

    static final Instant T = Instant.parse("2026-12-10T12:00:00.123456Z");

    @Test
    void cursorsRoundTripWithMicrosecondPrecision() {
        assertThat(QueryController.decodeTimeCursor(QueryController.encodeTimeCursor(T)))
                .isEqualTo(T);
        String id = UUID.randomUUID().toString();
        String cursor = QueryController.encodeFeedCursor(new AnomalyEvent(id, "i", "s", T, 0.9, "m"));
        assertThat(QueryController.decodeFeedCursor(cursor)).isEqualTo(new Position(T, id));
    }

    @Test
    void forgedCursorsAre400NotErrors() {
        for (String bad : new String[] {"%%%", "bm90LWEtbnVtYmVy", ""}) {
            assertThatThrownBy(() -> QueryController.decodeTimeCursor(bad))
                    .as(bad)
                    .isInstanceOf(ErrorResponseException.class);
        }
        String noUuid = QueryController.encodeTimeCursor(T); // one part only
        assertThatThrownBy(() -> QueryController.decodeFeedCursor(noUuid)).isInstanceOf(ErrorResponseException.class);
    }

    static ServiceHealth health(Instant lastSeen, double latencyMax, double errorAvg, long anomalies) {
        return new ServiceHealth("s", 1, 20, lastSeen, 10, latencyMax, errorAvg, anomalies);
    }

    @Test
    void healthFollowsTheSloBreachOfSpec91() {
        Instant now = T;
        assertThat(QueryController.health(health(now, 200, 1, 0), now)).isEqualTo("OK");
        assertThat(QueryController.health(health(now, 1001, 1, 0), now)).isEqualTo("DEGRADED");
        assertThat(QueryController.health(health(now, 200, 5.5, 0), now)).isEqualTo("DEGRADED");
        assertThat(QueryController.health(health(now, 1001, 1, 2), now)).isEqualTo("ANOMALOUS");
        assertThat(QueryController.health(health(now.minusSeconds(61), 200, 1, 0), now))
                .isEqualTo("STALE");
        assertThat(QueryController.health(health(now.minusSeconds(59), 200, 1, 0), now))
                .isEqualTo("OK");
    }
}
