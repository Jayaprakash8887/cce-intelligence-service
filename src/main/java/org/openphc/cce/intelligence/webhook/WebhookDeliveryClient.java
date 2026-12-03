package org.openphc.cce.intelligence.webhook;

import tools.jackson.databind.JsonNode;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.openphc.cce.intelligence.config.IntelligenceProperties;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.UUID;

@Slf4j
@Component
@RequiredArgsConstructor
public class WebhookDeliveryClient {

    private final WebClient webClient;
    private final IntelligenceProperties properties;
    private final MeterRegistry meterRegistry;

    /** Longest receiver answer kept in {@code delivery_result.errorMessage}. */
    static final int MAX_RECORDED_BODY_CHARS = 4000;

    /**
     * Delivers a FHIR payload to the webhook endpoint with a bounded retry.
     * Supports per-adaptor overrides for timeout and retries.
     * Computes HMAC-SHA256 signature if webhookSecret is configured.
     *
     * <p>Retry policy: a transient failure — HTTP 5xx, 408, 429, or no answer at all (timeout, connection
     * refused) — is retried up to {@code maxAttempts} calls in total, {@code retryInterval} apart. Any
     * other answer (4xx) is final and not retried. The result always carries the receiver's status and
     * its answer (or the transport error), so a failed delivery says why it failed.
     */
    public WebhookResult deliver(JsonNode payload, String endpointUrl, UUID deliveryId,
                                  UUID intelligenceEventId, JsonNode adaptorConfig) {
        int maxAttempts = Math.max(1, resolveMaxAttempts(adaptorConfig));
        int retryInterval = Math.max(0, resolveRetryInterval(adaptorConfig));
        String adaptorName = resolveAdaptorName(endpointUrl);

        Timer.Sample timerSample = Timer.start(meterRegistry);
        String body = payload.toString();

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                WebClient.RequestBodySpec request = webClient.post()
                        .uri(endpointUrl)
                        .header(HttpHeaders.CONTENT_TYPE, "application/fhir+json")
                        .header("X-CCE-Intelligence-Delivery-Id", deliveryId.toString())
                        .header("X-CCE-Intelligence-Event-Id", intelligenceEventId.toString());

                // HMAC-SHA256 signature if webhookSecret configured
                if (adaptorConfig != null && adaptorConfig.has("webhookSecret")
                        && !adaptorConfig.get("webhookSecret").isNull()) {
                    String secret = adaptorConfig.get("webhookSecret").asString();
                    String signature = computeHmacSha256(secret, body);
                    request.header("X-CCE-Signature-256", "sha256=" + signature);
                }

                // Add adaptor auth headers from config
                if (adaptorConfig != null && adaptorConfig.has("authHeader") && adaptorConfig.has("authValue")) {
                    String headerName = adaptorConfig.get("authHeader").asString();
                    String headerValue = adaptorConfig.get("authValue").asString();
                    request.header(headerName, headerValue);
                }
                if (adaptorConfig != null && adaptorConfig.has("customHeaders") && adaptorConfig.get("customHeaders").isObject()) {
                    adaptorConfig.get("customHeaders").properties().forEach(entry ->
                            request.header(entry.getKey(), entry.getValue().asString()));
                }

                ResponseEntity<String> response = request.bodyValue(body)
                        .retrieve()
                        .toEntity(String.class)
                        .block();
                int status = response != null ? response.getStatusCode().value() : 200;

                return stopTimer(timerSample, adaptorName, WebhookResult.success(status, attempt));

            } catch (WebClientResponseException ex) {
                int status = ex.getStatusCode().value();
                String answer = describe(ex);

                if (!isRetryable(status)) {
                    log.warn("Non-retryable error from webhook: status={}, url={}, deliveryId={}",
                            status, endpointUrl, deliveryId);
                    return stopTimer(timerSample, adaptorName, WebhookResult.failure(status, answer, attempt));
                }

                log.warn("Retryable error from webhook: status={}, url={}, attempt={}/{}",
                        status, endpointUrl, attempt, maxAttempts);

                if (attempt < maxAttempts) {
                    sleep(retryInterval);
                } else {
                    return stopTimer(timerSample, adaptorName, WebhookResult.failure(status, answer, attempt));
                }

            } catch (Exception ex) {
                log.warn("Webhook delivery error: url={}, attempt={}/{}, error={}",
                        endpointUrl, attempt, maxAttempts, ex.getMessage());

                if (attempt < maxAttempts) {
                    sleep(retryInterval);
                } else {
                    String error = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getName();
                    return stopTimer(timerSample, adaptorName, WebhookResult.failure(0, truncate(error), attempt));
                }
            }
        }

        // Unreachable: the loop runs at least once and every last attempt returns.
        return stopTimer(timerSample, adaptorName, WebhookResult.failure(0, "Max attempts exceeded", maxAttempts));
    }

    /** Whether an HTTP answer may succeed on a later attempt: 5xx, 408 Request Timeout, 429 Too Many Requests. */
    static boolean isRetryable(int status) {
        return status >= 500 || status == 408 || status == 429;
    }

    /** The receiver's answer for the record: its body, or the status line when the body is empty. */
    private static String describe(WebClientResponseException ex) {
        String responseBody = ex.getResponseBodyAsString();
        return truncate(responseBody != null && !responseBody.isBlank() ? responseBody : ex.getMessage());
    }

    static String truncate(String text) {
        if (text == null || text.length() <= MAX_RECORDED_BODY_CHARS) {
            return text;
        }
        return text.substring(0, MAX_RECORDED_BODY_CHARS) + "…[truncated]";
    }

    private int resolveMaxAttempts(JsonNode adaptorConfig) {
        if (adaptorConfig != null && adaptorConfig.has("retryOverride")) {
            JsonNode override = adaptorConfig.get("retryOverride");
            if (override.has("maxAttempts")) {
                return override.get("maxAttempts").asInt();
            }
        }
        return properties.getWebhook().getRetryAttempts();
    }

    private int resolveRetryInterval(JsonNode adaptorConfig) {
        if (adaptorConfig != null && adaptorConfig.has("retryOverride")) {
            JsonNode override = adaptorConfig.get("retryOverride");
            if (override.has("intervalMs")) {
                return override.get("intervalMs").asInt();
            }
        }
        return properties.getWebhook().getRetryIntervalMs();
    }

    private String resolveAdaptorName(String endpointUrl) {
        try {
            return new java.net.URI(endpointUrl).getHost();
        } catch (Exception e) {
            return "unknown";
        }
    }

    private String computeHmacSha256(String secret, String data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            SecretKeySpec keySpec = new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256");
            mac.init(keySpec);
            byte[] hash = mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException | InvalidKeyException e) {
            log.error("Failed to compute HMAC-SHA256 signature", e);
            throw new RuntimeException("HMAC computation failed", e);
        }
    }

    private WebhookResult stopTimer(Timer.Sample sample, String adaptorName, WebhookResult result) {
        sample.stop(Timer.builder("cce.intelligence.webhook.duration")
                .description("Webhook response time")
                .tag("adaptor_name", adaptorName)
                .register(meterRegistry));
        return result;
    }

    private void sleep(int millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
