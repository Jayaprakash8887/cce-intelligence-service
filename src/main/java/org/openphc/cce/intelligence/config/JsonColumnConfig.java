package org.openphc.cce.intelligence.config;

import org.hibernate.cfg.MappingSettings;
import org.hibernate.type.format.jackson.Jackson3JsonFormatMapper;
import org.springframework.boot.hibernate.autoconfigure.HibernatePropertiesCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Points Hibernate at its Jackson 3 mapper ({@link Jackson3JsonFormatMapper}) for every JSON column.
 *
 * <p>When Jackson 2 is also on the classpath, Hibernate would pick its Jackson 2 mapper, which fails on
 * the Jackson 3 {@code JsonNode} fields of the entities. The Jackson 3 mapper keeps Jackson 2's
 * defaults, so rows written before the move to Jackson 3 read back unchanged.
 */
@Configuration
public class JsonColumnConfig {

    @Bean
    public HibernatePropertiesCustomizer jsonColumnsUseJackson3() {
        return properties -> properties.put(MappingSettings.JSON_FORMAT_MAPPER, new Jackson3JsonFormatMapper());
    }
}
