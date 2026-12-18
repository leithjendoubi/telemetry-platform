package com.telemetry.analytics.query;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.function.Supplier;

/**
 * Cache of hot dashboard queries (FR-ANA-06: Caffeine, 5-30 s TTL) in front of the optimised queries. A result
 * whose window ends in the last minute lives {@link #FRESH} (new rows still arrive there); an older window lives
 * {@link #SETTLED}. Baseline B1 never uses it (spec 13.3: "no cache").
 */
public class CachingQueries implements Queries {

    static final Duration FRESH = Duration.ofSeconds(5);
    static final Duration SETTLED = Duration.ofSeconds(30);

    private record Key(String query, List<Object> args) {}

    private record Entry(Object value, Duration ttl) {}

    private final Queries delegate;
    private final Clock clock;
    private final Cache<Key, Entry> cache;

    public CachingQueries(Queries delegate, Clock clock, long maximumSize) {
        this.delegate = delegate;
        this.clock = clock;
        this.cache = Caffeine.newBuilder()
                .maximumSize(maximumSize)
                .expireAfter(new Expiry<Key, Entry>() {
                    @Override
                    public long expireAfterCreate(Key key, Entry entry, long currentTime) {
                        return entry.ttl().toNanos();
                    }

                    @Override
                    public long expireAfterUpdate(Key key, Entry entry, long currentTime, long currentDuration) {
                        return entry.ttl().toNanos();
                    }

                    @Override
                    public long expireAfterRead(Key key, Entry entry, long currentTime, long currentDuration) {
                        return currentDuration;
                    }
                })
                .build();
    }

    Duration ttl(Instant to) {
        return to.isAfter(clock.instant().minus(Duration.ofMinutes(1))) ? FRESH : SETTLED;
    }

    @SuppressWarnings("unchecked")
    private <T> T cached(String query, Instant to, Supplier<T> body, Object... args) {
        Key key = new Key(query, Arrays.asList(args));
        return (T) cache.get(key, k -> new Entry(body.get(), ttl(to))).value();
    }

    @Override
    public List<ServiceHealth> fleet(Instant from, Instant to) {
        return cached("fleet", to, () -> delegate.fleet(from, to), from, to);
    }

    @Override
    public List<Bucket> serviceSeries(String service, AggregateMetric metric, Instant from, Instant to, Granularity g) {
        return cached(
                "serviceSeries",
                to,
                () -> delegate.serviceSeries(service, metric, from, to, g),
                service,
                metric,
                from,
                to,
                g);
    }

    @Override
    public List<Point> instanceRaw(
            String instanceId, String column, Instant from, Instant to, Instant after, int limit) {
        return cached(
                "instanceRaw",
                to,
                () -> delegate.instanceRaw(instanceId, column, from, to, after, limit),
                instanceId,
                column,
                from,
                to,
                after,
                limit);
    }

    @Override
    public List<Point> instanceMinutes(String instanceId, AggregateMetric metric, Instant from, Instant to) {
        return cached(
                "instanceMinutes",
                to,
                () -> delegate.instanceMinutes(instanceId, metric, from, to),
                instanceId,
                metric,
                from,
                to);
    }

    @Override
    public List<AnomalyCount> anomalyCounts(Instant from, Instant to, String service, Granularity g) {
        return cached("anomalyCounts", to, () -> delegate.anomalyCounts(from, to, service, g), from, to, service, g);
    }

    @Override
    public List<AnomalyEvent> anomalyFeed(Instant from, Instant to, String service, Position before, int limit) {
        return cached(
                "anomalyFeed",
                to,
                () -> delegate.anomalyFeed(from, to, service, before, limit),
                from,
                to,
                service,
                before,
                limit);
    }

    @Override
    public List<TopEntry> top(AggregateMetric metric, Instant from, Instant to, int n) {
        return cached("top", to, () -> delegate.top(metric, from, to, n), metric, from, to, n);
    }

    @Override
    public Totals totals(Instant from, Instant to) {
        return cached("totals", to, () -> delegate.totals(from, to), from, to);
    }
}
