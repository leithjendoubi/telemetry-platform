package com.telemetry.baseline.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Settings of baseline B0 (application.yml, prefix {@code baseline}). The limits are those of the gateway, so the
 * two answer the same requests the same way (spec 13.1: identical payloads).
 *
 * @param detectionUrl base URL of the detection service (POST /v1/predict)
 * @param detectionTimeout connect and read timeout of that call
 * @param maxBodyBytes request body limit (256 KiB, spec 8.1)
 * @param maxEvents events per batch (spec 8.1)
 * @param maxEventAge oldest accepted event timestamp (spec 8.1)
 * @param maxClockSkew newest accepted event timestamp ahead of now (spec 8.1)
 * @param agentCacheTtl how long an agent lookup is reused (the gateway's 10 s, ADR-0008)
 */
@ConfigurationProperties(prefix = "baseline")
public record BaselineProperties(
        String detectionUrl,
        Duration detectionTimeout,
        int maxBodyBytes,
        int maxEvents,
        Duration maxEventAge,
        Duration maxClockSkew,
        Duration agentCacheTtl) {}
