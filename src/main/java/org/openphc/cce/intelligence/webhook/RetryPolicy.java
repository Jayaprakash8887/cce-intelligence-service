package org.openphc.cce.intelligence.webhook;

import org.openphc.cce.intelligence.config.IntelligenceProperties;
import tools.jackson.databind.JsonNode;

import java.time.Duration;

/**
 * How many calls one delivery may make, and the pause between them.
 *
 * <p>Comes from the adaptor's {@code config.retryOverride} when it has one, else from
 * {@code cce.intelligence.webhook.*}. There is always at least one call.
 */
public record RetryPolicy(int maxAttempts, int intervalMs) {

    public static RetryPolicy forAdaptor(JsonNode adaptorConfig, IntelligenceProperties.Webhook defaults) {
        JsonNode override = adaptorConfig != null ? adaptorConfig.get("retryOverride") : null;
        int maxAttempts = override != null && override.has("maxAttempts")
                ? override.get("maxAttempts").asInt() : defaults.getRetryAttempts();
        int intervalMs = override != null && override.has("intervalMs")
                ? override.get("intervalMs").asInt() : defaults.getRetryIntervalMs();
        return new RetryPolicy(Math.max(1, maxAttempts), Math.max(0, intervalMs));
    }

    /** The longest one delivery can take: every call runs to its timeouts, with a pause between calls. */
    public Duration longestDispatch(IntelligenceProperties.Webhook webhook) {
        long perCall = (long) webhook.getConnectTimeoutMs() + webhook.getReadTimeoutMs();
        return Duration.ofMillis(maxAttempts * perCall + (maxAttempts - 1L) * intervalMs);
    }
}
