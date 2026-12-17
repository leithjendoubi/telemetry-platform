package com.telemetry.alerting.domain;

/** One of the three key metrics that deviate most (anomaly.episode.v1 explanation[3]). */
public record Explanation(String feature, double value, double baseline, double zScore) {}
