package org.openphc.cce.intelligence.kafka;

import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.MapperFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * The JSON mapper for Kafka messages, shared by {@link KafkaJsonSerializer} and
 * {@link KafkaJsonDeserializer}.
 *
 * <p>It writes the same bytes Spring Kafka 3 wrote, so the message format does not change with the
 * move to Spring Kafka 4. Spring Kafka 4's own serializers, when named by class, build a mapper with
 * Jackson 3's defaults: they would write a {@code java.time} value as an ISO string instead of a
 * number, and sort the fields. This mapper keeps Jackson 2's defaults and the two settings Spring
 * Kafka 3 added ({@code DEFAULT_VIEW_INCLUSION} and {@code FAIL_ON_UNKNOWN_PROPERTIES} off).
 *
 * <p>On read it accepts both forms of a timestamp, the number and the ISO string.
 */
public final class KafkaJson {

    static final JsonMapper MAPPER = JsonMapper.builderWithJackson2Defaults()
            .disable(MapperFeature.DEFAULT_VIEW_INCLUSION)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    private KafkaJson() {
    }
}
