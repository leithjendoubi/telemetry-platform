package com.telemetry.alerting.domain;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Who caused a timeline entry (spec 7.3 value object). Operators are named; {@link #DETECTION} applies episode
 * records and {@link #SYSTEM} resolves alerts whose episode can no longer close.
 */
public record Actor(String name, Role role) {

    public enum Role {
        OPERATOR,
        ADMIN,
        SERVICE
    }

    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._@-]{0,127}");

    public static final Actor DETECTION = new Actor("detection", Role.SERVICE);
    public static final Actor SYSTEM = new Actor("system", Role.SERVICE);

    public Actor {
        Objects.requireNonNull(role, "role");
        if (name == null || !NAME.matcher(name).matches()) {
            throw new InvalidCommandException("actor must match " + NAME.pattern());
        }
    }

    public static Actor operator(String name) {
        return new Actor(name, Role.OPERATOR);
    }
}
