package com.telemetry.alerting.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** FR-ALR-03, 04 and AT-07: scope, TTL of 15 minutes to 7 days, expiry without a background job. */
class SuppressionRuleTest {

    static final Instant T0 = Instant.parse("2026-12-17T10:00:00Z");
    static final Actor JANE = Actor.operator("jane");

    static SuppressionRule rule(ScopeType type, String value, Duration ttl) {
        return SuppressionRule.create(UUID.randomUUID(), type, value, ttl, new Reason("maintenance"), JANE, T0);
    }

    @Test
    void serviceScopeMatchesEveryInstanceOfTheServiceOnly() {
        SuppressionRule r = rule(ScopeType.SERVICE, "checkout-api", Duration.ofMinutes(30));
        assertThat(r.matches(new Subject("checkout-api", "checkout-api-01"), T0))
                .isTrue();
        assertThat(r.matches(new Subject("checkout-api", "checkout-api-09"), T0))
                .isTrue();
        assertThat(r.matches(new Subject("payment-api", "payment-api-01"), T0)).isFalse();
    }

    @Test
    void instanceScopeMatchesThatInstanceOnly() {
        SuppressionRule r = rule(ScopeType.INSTANCE, "checkout-api-07", Duration.ofMinutes(30));
        assertThat(r.matches(new Subject("checkout-api", "checkout-api-07"), T0))
                .isTrue();
        assertThat(r.matches(new Subject("checkout-api", "checkout-api-01"), T0))
                .isFalse();
    }

    @Test
    void theRuleExpiresByItself() {
        SuppressionRule r = rule(ScopeType.SERVICE, "checkout-api", Duration.ofMinutes(15));
        Subject s = new Subject("checkout-api", "checkout-api-01");
        assertThat(r.matches(s, T0.plus(Duration.ofMinutes(15)).minusMillis(1))).isTrue();
        assertThat(r.matches(s, T0.plus(Duration.ofMinutes(15)))).isFalse();
        assertThat(r.active()).isTrue(); // the flag is only for the audit ...
        assertThat(r.expire(T0.plus(Duration.ofMinutes(16)))).isTrue(); // ... and set by the expiry job
        assertThat(r.active()).isFalse();
        assertThat(r.endedAt()).isEqualTo(r.expiresAt());
        assertThat(r.endedBy()).isEqualTo("system");
        assertThat(r.expire(T0.plus(Duration.ofMinutes(17)))).isFalse();
    }

    @Test
    void anOperatorCanEndItEarly() {
        SuppressionRule r = rule(ScopeType.INSTANCE, "checkout-api-07", Duration.ofHours(2));
        assertThat(r.end(JANE, T0.plusSeconds(60))).isTrue();
        assertThat(r.matches(new Subject("checkout-api", "checkout-api-07"), T0.plusSeconds(61)))
                .isFalse();
        assertThat(r.endedBy()).isEqualTo("jane");
        assertThat(r.end(JANE, T0.plusSeconds(62))).isFalse();
    }

    @Test
    void ttlIs15MinutesTo7Days() {
        rule(ScopeType.SERVICE, "checkout-api", Duration.ofMinutes(15));
        rule(ScopeType.SERVICE, "checkout-api", Duration.ofDays(7));
        assertThatThrownBy(() -> rule(ScopeType.SERVICE, "checkout-api", Duration.ofMinutes(14)))
                .isInstanceOf(InvalidCommandException.class);
        assertThatThrownBy(() -> rule(
                        ScopeType.SERVICE, "checkout-api", Duration.ofDays(7).plusSeconds(1)))
                .isInstanceOf(InvalidCommandException.class);
    }

    @Test
    void scopeAndReasonAreChecked() {
        assertThatThrownBy(() -> rule(ScopeType.SERVICE, "checkout api", Duration.ofHours(1)))
                .isInstanceOf(InvalidCommandException.class);
        assertThatThrownBy(() -> rule(null, "checkout-api", Duration.ofHours(1)))
                .isInstanceOf(InvalidCommandException.class);
        assertThatThrownBy(() -> SuppressionRule.create(
                        UUID.randomUUID(),
                        ScopeType.SERVICE,
                        "checkout-api",
                        Duration.ofHours(1),
                        new Reason("x"),
                        JANE,
                        T0))
                .isInstanceOf(InvalidCommandException.class);
    }
}
