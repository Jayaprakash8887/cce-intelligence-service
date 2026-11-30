package org.openphc.cce.intelligence.config;

import org.hibernate.cfg.MappingSettings;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.lang.reflect.Type;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * The JSON columns hold delivery payloads, audit details and adaptor settings. A row written before
 * the move to Jackson 3 must read back the same, and a new row must be written in the same shape.
 */
class JsonColumnConfigTest {

    /** Exposes the two protected methods Hibernate calls. */
    private static final class Columns extends JsonColumnFormatMapper {
        <T> T read(String json, Type type) {
            return fromString(json, type);
        }

        <T> String write(T value, Type type) {
            return toString(value, type);
        }
    }

    private final Columns columns = new Columns();

    @Test
    void hibernateIsPointedAtTheJackson3Mapper() {
        Map<String, Object> properties = new HashMap<>();

        new JsonColumnConfig().jsonColumnsUseJackson3().customize(properties);

        assertInstanceOf(JsonColumnFormatMapper.class, properties.get(MappingSettings.JSON_FORMAT_MAPPER));
    }

    @Test
    void aJsonNodeColumnRoundTrips() {
        String stored = "{\"resourceType\":\"Encounter\",\"count\":2,\"codes\":[\"a\",\"b\"]}";

        JsonNode node = columns.read(stored, JsonNode.class);

        assertEquals("Encounter", node.get("resourceType").asString());
        assertEquals(2, node.get("count").asInt());
        assertEquals(stored, columns.write(node, JsonNode.class));
    }

    @Test
    void aPlainColumnKeepsItsFieldOrder() {
        // Jackson 3 sorts properties alphabetically by default; the stored shape must not change.
        record Row(String zeta, String alpha) {
        }

        assertEquals("{\"zeta\":\"z\",\"alpha\":\"a\"}", columns.write(new Row("z", "a"), Row.class));
    }

    @Test
    void aListColumnRoundTrips() {
        List<?> list = columns.read("[\"x\",\"y\"]", List.class);

        assertEquals(List.of("x", "y"), list);
    }
}
