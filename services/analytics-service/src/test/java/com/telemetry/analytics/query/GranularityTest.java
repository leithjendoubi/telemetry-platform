package com.telemetry.analytics.query;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/** FR-ANA-03 automatic granularity and the Q1-Q7 mapping of the contract (analytics-api.yaml 1.0.0). */
class GranularityTest {

    static final Instant T = Instant.parse("2026-12-10T12:00:00Z");
    static final List<Granularity> SERVICE = List.of(Granularity.MINUTE, Granularity.FIVE_MINUTES, Granularity.HOUR);

    @Test
    void pointsCountAlignedBucketsIncludingAPartialFirstOne() {
        assertThat(Granularity.MINUTE.points(T, T.plus(Duration.ofHours(1)))).isEqualTo(60);
        assertThat(Granularity.MINUTE.points(T.plusSeconds(30), T.plus(Duration.ofHours(1))))
                .isEqualTo(60); // 12:00 bucket (partial) .. 12:59
        assertThat(Granularity.MINUTE.points(T.plusSeconds(30), T.plusSeconds(61)))
                .isEqualTo(2);
        assertThat(Granularity.RAW.points(T, T.plus(Duration.ofHours(6)))).isEqualTo(1440);
        assertThat(Granularity.HOUR.points(T, T.plus(Duration.ofDays(30)))).isEqualTo(720);
    }

    @Test
    void autoPicksTheFinestThatFitsTheWorkloadQueries() {
        // Q2: 1 h -> 1 min; Q3: 24 h with maxPoints 300 -> 5 min; Q7: 30 days -> 1 h
        assertThat(Granularity.auto(T, T.plus(Duration.ofHours(1)), 2000, SERVICE))
                .contains(Granularity.MINUTE);
        assertThat(Granularity.auto(T, T.plus(Duration.ofHours(24)), 300, SERVICE))
                .contains(Granularity.FIVE_MINUTES);
        assertThat(Granularity.auto(T, T.plus(Duration.ofDays(30)), 2000, SERVICE))
                .contains(Granularity.HOUR);
        // 24 h fits 1 min at the default limit (1,440 <= 2,000)
        assertThat(Granularity.auto(T, T.plus(Duration.ofHours(24)), 2000, SERVICE))
                .contains(Granularity.MINUTE);
        assertThat(Granularity.auto(T, T.plus(Duration.ofDays(30)), 100, SERVICE))
                .isEmpty();
    }

    @Test
    void parseKnowsAutoAndTheLabelsOnly() {
        assertThat(Granularity.parse("auto")).isEqualTo(Optional.empty());
        assertThat(Granularity.parse("5m")).contains(Granularity.FIVE_MINUTES);
        assertThat(Granularity.parse("raw")).contains(Granularity.RAW);
        assertThatThrownBy(() -> Granularity.parse("2m")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aggregateMetricsMapToTheIngestContract() {
        assertThat(AggregateMetric.forIngestMetric("httpLatencyP95Ms")).contains(AggregateMetric.LATENCY);
        assertThat(AggregateMetric.forIngestMetric("memoryUsedBytes")).isEmpty(); // no aggregate of bytes
        assertThat(AggregateMetric.fromApiName("anomalyRate")).contains(AggregateMetric.ANOMALY_RATE);
        assertThat(List.of(AggregateMetric.values()).stream().filter(AggregateMetric::hasMax))
                .containsExactly(AggregateMetric.CPU, AggregateMetric.LATENCY); // the /top metrics
    }
}
