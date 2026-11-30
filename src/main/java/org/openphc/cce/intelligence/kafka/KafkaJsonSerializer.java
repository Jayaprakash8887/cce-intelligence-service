package org.openphc.cce.intelligence.kafka;

import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

/**
 * Spring Kafka's JSON serializer with {@link KafkaJson}'s mapper, so a message is written exactly as
 * before the move to Spring Kafka 4.
 *
 * <p>Name it wherever a producer names its value serializer, for example
 * {@code spring.kafka.producer.value-serializer}. It takes the same {@code spring.json.*} settings.
 */
public class KafkaJsonSerializer<T> extends JacksonJsonSerializer<T> {

    public KafkaJsonSerializer() {
        super(KafkaJson.MAPPER);
    }
}
