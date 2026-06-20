package com.cdc.connect.transforms;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

class JsonDebeziumFlattenTest {
    private final JsonDebeziumFlatten.Value<SourceRecord> transform = new JsonDebeziumFlatten.Value<>();

    @Test
    void unwrapsPayloadAfterAndFlattensNestedJson() {
        transform.configure(Map.of(
                JsonDebeziumFlatten.DELIMITER_CONFIG, "_",
                JsonDebeziumFlatten.ADD_FIELDS_CONFIG, "op"));

        SourceRecord result = transform.apply(record("""
                {
                  "schema": {},
                  "payload": {
                    "before": null,
                    "after": {
                      "id": 1,
                      "customer": {
                        "name": "Budi"
                      }
                    },
                    "op": "c"
                  }
                }
                """));

        Map<?, ?> value = (Map<?, ?>) result.value();
        assertEquals(1, value.get("id"));
        assertEquals("Budi", value.get("customer_name"));
        assertEquals("c", value.get("op"));
    }

    @Test
    void rewritesDeleteUsingBeforePayload() {
        transform.configure(Map.of(
                JsonDebeziumFlatten.DELIMITER_CONFIG, "_",
                JsonDebeziumFlatten.DELETE_HANDLING_MODE_CONFIG, "rewrite",
                JsonDebeziumFlatten.ADD_FIELDS_CONFIG, "op"));

        SourceRecord result = transform.apply(record("""
                {
                  "payload": {
                    "before": {
                      "id": 1,
                      "customer": {
                        "name": "Budi"
                      }
                    },
                    "after": null,
                    "op": "d"
                  }
                }
                """));

        Map<?, ?> value = (Map<?, ?>) result.value();
        assertEquals(1, value.get("id"));
        assertEquals("Budi", value.get("customer_name"));
        assertEquals(true, value.get("__deleted"));
        assertEquals("d", value.get("op"));
    }

    @Test
    void flattensPlainJsonWhenNoDebeziumEnvelopeExists() {
        transform.configure(Map.of(JsonDebeziumFlatten.DELIMITER_CONFIG, "_"));

        SourceRecord result = transform.apply(record("""
                {
                  "id": 1,
                  "customer": {
                    "name": "Budi"
                  }
                }
                """));

        Map<?, ?> value = (Map<?, ?>) result.value();
        assertEquals(1, value.get("id"));
        assertEquals("Budi", value.get("customer_name"));
    }

    @Test
    void dropsTombstoneValuesByDefault() {
        transform.configure(Map.of());

        assertNull(transform.apply(record(null)));
    }

    private SourceRecord record(String value) {
        byte[] bytes = value == null ? null : value.getBytes(StandardCharsets.UTF_8);
        return new SourceRecord(
                Map.of("server", "test"),
                Map.of("offset", 1),
                "source-topic",
                0,
                Schema.STRING_SCHEMA,
                "key",
                Schema.BYTES_SCHEMA,
                bytes);
    }
}
