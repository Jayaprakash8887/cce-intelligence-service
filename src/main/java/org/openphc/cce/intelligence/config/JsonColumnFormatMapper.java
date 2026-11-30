package org.openphc.cce.intelligence.config;

import org.hibernate.type.format.AbstractJsonFormatMapper;
import tools.jackson.databind.json.JsonMapper;

import java.lang.reflect.Type;

/**
 * Reads and writes the JSON columns ({@code @JdbcTypeCode(SqlTypes.JSON)}) with Jackson 3.
 *
 * <p>Hibernate 7.2's own JSON mapper is built on Jackson 2, so it cannot read a Jackson 3
 * {@code tools.jackson.databind.JsonNode} field. This one does the same job with Jackson 3.
 *
 * <p>It keeps Jackson 2's defaults, as Hibernate's mapper did, so rows already in the database read
 * back unchanged and new rows are written in the same shape.
 */
public class JsonColumnFormatMapper extends AbstractJsonFormatMapper {

    private final JsonMapper jsonMapper = JsonMapper.builderWithJackson2Defaults().build();

    @Override
    protected <T> T fromString(CharSequence charSequence, Type type) {
        return jsonMapper.readValue(charSequence.toString(), jsonMapper.constructType(type));
    }

    @Override
    protected <T> String toString(T value, Type type) {
        return jsonMapper.writerFor(jsonMapper.constructType(type)).writeValueAsString(value);
    }
}
