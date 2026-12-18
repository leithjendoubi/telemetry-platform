package com.telemetry.analytics.query;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** FR-ANA-06: hot queries are cached 5 s (window ending in the last minute) or 30 s (older window). */
class CachingQueriesTest {

    static final Instant NOW = Instant.parse("2026-12-10T12:00:00Z");

    /** Answers a different list on every call, so a cache hit is visible. */
    static final class Counting extends NaiveQueries {
        final AtomicInteger calls = new AtomicInteger();

        Counting() {
            super(null, null);
        }

        @Override
        public List<TopEntry> top(AggregateMetric metric, Instant from, Instant to, int n) {
            return List.of(new TopEntry("i-" + calls.incrementAndGet(), "s", n));
        }

        @Override
        public Totals totals(Instant from, Instant to) {
            return new Totals(calls.incrementAndGet(), 0, 0, 0, null);
        }
    }

    @Test
    void sameArgumentsHitTheCacheAndOthersDoNot() {
        Counting delegate = new Counting();
        CachingQueries cache = new CachingQueries(delegate, Clock.fixed(NOW, ZoneOffset.UTC), 100);
        Instant from = NOW.minus(Duration.ofHours(24));
        List<Queries.TopEntry> first = cache.top(AggregateMetric.CPU, from, NOW, 10);
        assertThat(cache.top(AggregateMetric.CPU, from, NOW, 10)).isEqualTo(first);
        assertThat(cache.top(AggregateMetric.CPU, from, NOW, 5)).isNotEqualTo(first);
        assertThat(cache.top(AggregateMetric.LATENCY, from, NOW, 10)).isNotEqualTo(first);
        cache.totals(from, NOW); // another query with the same window is another entry
        assertThat(delegate.calls).hasValue(4);
    }

    @Test
    void ttlDependsOnHowFreshTheWindowIs() {
        CachingQueries cache = new CachingQueries(new Counting(), Clock.fixed(NOW, ZoneOffset.UTC), 100);
        assertThat(cache.ttl(NOW)).isEqualTo(Duration.ofSeconds(5));
        assertThat(cache.ttl(NOW.minusSeconds(59))).isEqualTo(Duration.ofSeconds(5));
        assertThat(cache.ttl(NOW.minusSeconds(61))).isEqualTo(Duration.ofSeconds(30));
    }

    @Test
    void entriesExpire() throws InterruptedException {
        Counting delegate = new Counting();
        // expiry runs on Caffeine's own ticker (real time): a fresh window (TTL 5 s) is read again after 5 s
        CachingQueries cache = new CachingQueries(delegate, Clock.systemUTC(), 100);
        Instant to = Instant.now();
        cache.totals(to.minusSeconds(300), to);
        cache.totals(to.minusSeconds(300), to);
        assertThat(delegate.calls).hasValue(1);
        Thread.sleep(Duration.ofSeconds(5).plusMillis(300));
        cache.totals(to.minusSeconds(300), to);
        assertThat(delegate.calls).hasValue(2);
    }
}
