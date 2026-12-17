package com.telemetry.alerting.domain;

/** An operator's reason (spec 7.3 value object): trimmed, at most 1000 characters. */
public record Reason(String text) {

    public static final int MAX_LENGTH = 1000;
    public static final int MIN_LENGTH_WHEN_REQUIRED = 5;

    public Reason {
        text = text == null ? null : text.strip();
        if (text != null && text.isEmpty()) {
            text = null;
        }
        if (text != null && text.length() > MAX_LENGTH) {
            throw new InvalidCommandException("reason longer than " + MAX_LENGTH + " characters");
        }
    }

    public static Reason none() {
        return new Reason(null);
    }

    /** Spec 7.3: a false-positive override (and a suppression) needs at least 5 characters. */
    public static Reason required(String text) {
        Reason r = new Reason(text);
        if (r.text() == null || r.text().length() < MIN_LENGTH_WHEN_REQUIRED) {
            throw new InvalidCommandException("reason must have at least " + MIN_LENGTH_WHEN_REQUIRED + " characters");
        }
        return r;
    }
}
