package org.openphc.cce.intelligence.config;

import org.hibernate.cfg.MappingSettings;
import org.hibernate.type.format.jackson.Jackson3JsonFormatMapper;
import org.springframework.boot.hibernate.autoconfigure.HibernatePropertiesCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.json.JsonMapper;

/**
 * Points Hibernate at its Jackson 3 mapper ({@link Jackson3JsonFormatMapper}) for every JSON column.
 *
 * <p>When Jackson 2 is also on the classpath, Hibernate would pick its Jackson 2 mapper, which fails on
 * the Jackson 3 {@code JsonNode} fields of the entities. The mapper uses Jackson 3's defaults. Every
 * JSON column is a {@code JsonNode}, so a stored row keeps its fields and their order.
 */
@Configuration
public class JsonColumnConfig {

    @Bean
    public HibernatePropertiesCustomizer jsonColumnsUseJackson3() {
        return properties -> properties.put(MappingSettings.JSON_FORMAT_MAPPER,
                new Jackson3JsonFormatMapper(JsonMapper.builder().build()));
    }
}
