package com.telemetry.baseline.auth;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * API-key check of B0 (spec 8.1): the SHA-256 of the key is looked up in the agent table of baseline_db (the same
 * schema and dev seed as ingestion_db), blocking JDBC on the request thread. Lookups are cached like the gateway's
 * (10 s), so the comparison with the platform is about the request path, not about caching.
 */
public class AgentStore {

    /** A registered agent. {@code active} is false for status REVOKED. */
    public record Agent(String agentId, Set<String> allowedServices, boolean active) {}

    private final JdbcTemplate jdbc;
    private final Cache<String, Optional<Agent>> cache;

    public AgentStore(JdbcTemplate jdbc, Duration ttl) {
        this.jdbc = jdbc;
        this.cache =
                Caffeine.newBuilder().expireAfterWrite(ttl).maximumSize(10_000).build();
    }

    /** The agent owning this key, or empty when the key is unknown. Database errors propagate (503, never 401). */
    public Optional<Agent> byApiKey(String apiKey) {
        return cache.get(sha256(apiKey), this::load);
    }

    private Optional<Agent> load(String hash) {
        List<Agent> found = jdbc.query(
                "SELECT agent_id, allowed_services, status FROM agent WHERE api_key_hash = ?",
                (rs, i) -> new Agent(
                        rs.getString(1),
                        Set.of((String[]) rs.getArray(2).getArray()),
                        "ACTIVE".equals(rs.getString(3))),
                hash);
        return found.stream().findFirst();
    }

    static String sha256(String value) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is part of every Java runtime", e);
        }
    }
}
