package org.openphc.cce.intelligence.config;

import org.hibernate.cfg.MappingSettings;
import org.springframework.boot.hibernate.autoconfigure.HibernatePropertiesCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Points Hibernate at {@link JsonColumnFormatMapper} for every JSON column.
 *
 * <p>Without it Hibernate falls back to its Jackson 2 mapper, which fails on the Jackson 3
 * {@code JsonNode} fields of the entities.
 */
@Configuration
public class JsonColumnConfig {

    @Bean
    public HibernatePropertiesCustomizer jsonColumnsUseJackson3() {
        return properties -> properties.put(MappingSettings.JSON_FORMAT_MAPPER, new JsonColumnFormatMapper());
    }
}
