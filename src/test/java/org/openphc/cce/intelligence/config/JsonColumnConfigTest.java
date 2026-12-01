package org.openphc.cce.intelligence.config;

import org.hibernate.cfg.MappingSettings;
import org.hibernate.type.format.jackson.Jackson3JsonFormatMapper;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * The JSON columns hold delivery payloads, audit details and adaptor settings, all as {@code JsonNode}.
 * Hibernate reads and writes them with Jackson 3's defaults. A stored row must read back the same.
 */
class JsonColumnConfigTest {

    private final Jackson3JsonFormatMapper columns = configuredMapper();

    private static Jackson3JsonFormatMapper configuredMapper() {
        Map<String, Object> properties = new HashMap<>();
        new JsonColumnConfig().jsonColumnsUseJackson3().customize(properties);
        return (Jackson3JsonFormatMapper) properties.get(MappingSettings.JSON_FORMAT_MAPPER);
    }

    @Test
    void hibernateIsPointedAtTheJackson3Mapper() {
        assertInstanceOf(Jackson3JsonFormatMapper.class, columns);
    }

    @Test
    void aJsonNodeColumnRoundTrips() {
        // A JsonNode keeps its fields in the order they were stored: Jackson 3 sorts only Java classes.
        String stored = "{\"resourceType\":\"Encounter\",\"count\":2,\"codes\":[\"a\",\"b\"]}";

        JsonNode node = columns.fromString(stored, JsonNode.class);

        assertEquals("Encounter", node.get("resourceType").asString());
        assertEquals(2, node.get("count").asInt());
        assertEquals(stored, columns.toString(node, JsonNode.class));
    }

    @Test
    void aRecordColumnKeepsItsFieldOrder() {
        // Jackson 3 sorts the fields of a class, but a record keeps the order it declares them in.
        record Row(String zeta, String alpha) {
        }

        assertEquals("{\"zeta\":\"z\",\"alpha\":\"a\"}", columns.toString(new Row("z", "a"), Row.class));
    }

    @Test
    void aListColumnRoundTrips() {
        List<?> list = columns.fromString("[\"x\",\"y\"]", List.class);

        assertEquals(List.of("x", "y"), list);
    }
}
