package org.openphc.cce.intelligence.kafka;

import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;

/**
 * Spring Kafka's JSON deserializer with {@link KafkaJson}'s mapper, so it reads messages exactly as
 * before the move to Spring Kafka 4, including timestamps written as numbers.
 *
 * <p>Name it wherever a consumer names its value deserializer, including as the delegate of an
 * {@code ErrorHandlingDeserializer}. It takes the same {@code spring.json.*} settings.
 */
public class KafkaJsonDeserializer<T> extends JacksonJsonDeserializer<T> {

    public KafkaJsonDeserializer() {
        super(KafkaJson.MAPPER);
    }
}
