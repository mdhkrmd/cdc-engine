package com.cdc.connect.transforms;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.transforms.Transformation;

public abstract class JsonDebeziumFlatten<R extends ConnectRecord<R>> implements Transformation<R> {
    public static final String DELIMITER_CONFIG = "delimiter";
    public static final String UNWRAP_DEBEZIUM_CONFIG = "unwrap.debezium";
    public static final String ADD_FIELDS_CONFIG = "add.fields";
    public static final String ADD_FIELDS_PREFIX_CONFIG = "add.fields.prefix";
    public static final String DROP_TOMBSTONES_CONFIG = "drop.tombstones";
    public static final String DELETE_HANDLING_MODE_CONFIG = "delete.handling.mode";

    private static final String DELETE_MODE_REWRITE = "rewrite";
    private static final String DELETE_MODE_DROP = "drop";
    private static final String DELETE_MODE_NONE = "none";

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};

    public static final ConfigDef CONFIG_DEF = new ConfigDef()
            .define(
                    DELIMITER_CONFIG,
                    ConfigDef.Type.STRING,
                    "_",
                    ConfigDef.Importance.MEDIUM,
                    "Delimiter used when nested JSON fields are flattened.")
            .define(
                    UNWRAP_DEBEZIUM_CONFIG,
                    ConfigDef.Type.BOOLEAN,
                    true,
                    ConfigDef.Importance.MEDIUM,
                    "When true, use Debezium payload.after/after as the row before flattening.")
            .define(
                    ADD_FIELDS_CONFIG,
                    ConfigDef.Type.LIST,
                    "op",
                    ConfigDef.Importance.LOW,
                    "Debezium metadata fields copied from the envelope into the flattened row.")
            .define(
                    ADD_FIELDS_PREFIX_CONFIG,
                    ConfigDef.Type.STRING,
                    "",
                    ConfigDef.Importance.LOW,
                    "Prefix added to metadata fields copied with add.fields.")
            .define(
                    DROP_TOMBSTONES_CONFIG,
                    ConfigDef.Type.BOOLEAN,
                    true,
                    ConfigDef.Importance.MEDIUM,
                    "When true, null values and empty delete tombstones are dropped.")
            .define(
                    DELETE_HANDLING_MODE_CONFIG,
                    ConfigDef.Type.STRING,
                    DELETE_MODE_REWRITE,
                    ConfigDef.ValidString.in(DELETE_MODE_REWRITE, DELETE_MODE_DROP, DELETE_MODE_NONE),
                    ConfigDef.Importance.MEDIUM,
                    "Delete event handling: rewrite, drop, or none.");

    private String delimiter;
    private boolean unwrapDebezium;
    private List<String> addFields;
    private String addFieldsPrefix;
    private boolean dropTombstones;
    private String deleteHandlingMode;

    @Override
    public void configure(Map<String, ?> configs) {
        Map<String, ?> parsed = CONFIG_DEF.parse(configs);
        delimiter = ((String) parsed.get(DELIMITER_CONFIG)).trim();
        if (delimiter.isEmpty()) {
            throw new ConfigException(DELIMITER_CONFIG, delimiter, "Delimiter must not be empty");
        }

        unwrapDebezium = (Boolean) parsed.get(UNWRAP_DEBEZIUM_CONFIG);
        addFields = normalizeList(parsed.get(ADD_FIELDS_CONFIG));
        addFieldsPrefix = (String) parsed.get(ADD_FIELDS_PREFIX_CONFIG);
        dropTombstones = (Boolean) parsed.get(DROP_TOMBSTONES_CONFIG);
        deleteHandlingMode = ((String) parsed.get(DELETE_HANDLING_MODE_CONFIG)).toLowerCase(Locale.ROOT);
    }

    @Override
    public R apply(R record) {
        if (record == null) {
            return null;
        }

        Object originalValue = operatingValue(record);
        if (originalValue == null) {
            return dropTombstones ? null : record;
        }

        Map<String, Object> root = toMap(originalValue);
        Map<String, Object> transformedValue = transform(root);
        if (transformedValue == null) {
            return null;
        }

        return newRecord(record, transformedValue);
    }

    @Override
    public ConfigDef config() {
        return CONFIG_DEF;
    }

    @Override
    public void close() {
        // No resources to close.
    }

    public String version() {
        return "1.0.0";
    }

    protected abstract Object operatingValue(R record);

    protected abstract R newRecord(R record, Object transformedValue);

    private Map<String, Object> transform(Map<String, Object> root) {
        Map<String, Object> envelope = root;
        if (unwrapDebezium) {
            Map<String, Object> payload = asMap(root.get("payload"));
            if (payload != null) {
                envelope = payload;
            }
        }

        if (!unwrapDebezium || !looksLikeDebeziumEnvelope(envelope)) {
            return flatten(envelope);
        }

        Object op = firstNonNull(lookup(envelope, "op"), lookup(root, "payload.op"));
        boolean deleteEvent = isDeleteOp(op);
        Map<String, Object> after = asMap(envelope.get("after"));
        Map<String, Object> before = asMap(envelope.get("before"));

        Map<String, Object> row;
        if (after != null) {
            row = after;
        } else if (deleteEvent) {
            if (DELETE_MODE_DROP.equals(deleteHandlingMode)) {
                return null;
            }
            row = before != null ? before : new LinkedHashMap<>();
        } else if (envelope.containsKey("after") && dropTombstones) {
            return null;
        } else if (envelope.containsKey("after")) {
            row = new LinkedHashMap<>();
        } else {
            row = envelope;
        }

        Map<String, Object> flattened = flatten(row);
        if (DELETE_MODE_REWRITE.equals(deleteHandlingMode) && deleteEvent) {
            flattened.put("__deleted", true);
        }

        addMetadataFields(flattened, envelope, root);
        return flattened;
    }

    private void addMetadataFields(
            Map<String, Object> flattened,
            Map<String, Object> envelope,
            Map<String, Object> root) {
        for (String field : addFields) {
            Object value = firstNonNull(lookup(envelope, field), lookup(root, field));
            if (value == null) {
                continue;
            }

            String outputField = addFieldsPrefix + field.replace(".", delimiter);
            flattened.put(outputField, value);
        }
    }

    private Map<String, Object> flatten(Map<String, Object> source) {
        Map<String, Object> result = new LinkedHashMap<>();
        flattenInto(result, "", source);
        return result;
    }

    private void flattenInto(Map<String, Object> result, String prefix, Map<String, Object> source) {
        for (Map.Entry<String, Object> entry : source.entrySet()) {
            String key = entry.getKey();
            String outputKey = prefix.isEmpty() ? key : prefix + delimiter + key;
            Object value = entry.getValue();

            Map<String, Object> nested = asMap(value);
            if (nested != null) {
                flattenInto(result, outputKey, nested);
                continue;
            }

            result.put(outputKey, value);
        }
    }

    private Map<String, Object> toMap(Object value) {
        if (value instanceof Map<?, ?> map) {
            return normalizeMap(map);
        }

        if (value instanceof Struct struct) {
            return structToMap(struct);
        }

        String json = toJsonString(value);
        try {
            return OBJECT_MAPPER.readValue(json, MAP_TYPE);
        } catch (JsonProcessingException e) {
            throw new DataException("JsonDebeziumFlatten requires value JSON object", e);
        }
    }

    private String toJsonString(Object value) {
        if (value instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }

        if (value instanceof ByteBuffer buffer) {
            ByteBuffer copy = buffer.asReadOnlyBuffer();
            byte[] bytes = new byte[copy.remaining()];
            copy.get(bytes);
            return new String(bytes, StandardCharsets.UTF_8);
        }

        if (value instanceof CharSequence text) {
            return text.toString();
        }

        throw new DataException(
                "JsonDebeziumFlatten supports byte[], ByteBuffer, String, Struct, or Map values. Found: "
                        + value.getClass().getName());
    }

    private Map<String, Object> structToMap(Struct struct) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (Field field : struct.schema().fields()) {
            result.put(field.name(), normalizeValue(struct.get(field)));
        }
        return result;
    }

    private Map<String, Object> normalizeMap(Map<?, ?> source) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : source.entrySet()) {
            if (entry.getKey() == null) {
                continue;
            }
            result.put(String.valueOf(entry.getKey()), normalizeValue(entry.getValue()));
        }
        return result;
    }

    private Object normalizeValue(Object value) {
        if (value instanceof Map<?, ?> map) {
            return normalizeMap(map);
        }

        if (value instanceof Struct struct) {
            return structToMap(struct);
        }

        if (value instanceof List<?> list) {
            List<Object> normalizedList = new ArrayList<>(list.size());
            for (Object item : list) {
                normalizedList.add(normalizeValue(item));
            }
            return normalizedList;
        }

        return value;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> asMap(Object value) {
        if (value instanceof Map<?, ?> map) {
            return (Map<String, Object>) normalizeMap(map);
        }

        if (value instanceof Struct struct) {
            return structToMap(struct);
        }

        return null;
    }

    private Object lookup(Map<String, Object> source, String path) {
        Object current = source;
        for (String part : path.split("\\.")) {
            if (!(current instanceof Map<?, ?> map)) {
                return null;
            }
            current = map.get(part);
        }
        return current;
    }

    private boolean looksLikeDebeziumEnvelope(Map<String, Object> value) {
        return value.containsKey("after") || value.containsKey("before") || value.containsKey("op");
    }

    private boolean isDeleteOp(Object op) {
        return op != null && "d".equalsIgnoreCase(String.valueOf(op));
    }

    private Object firstNonNull(Object first, Object second) {
        return first != null ? first : second;
    }

    private List<String> normalizeList(Object raw) {
        List<String> values = new ArrayList<>();
        if (raw instanceof List<?> list) {
            for (Object item : list) {
                String value = String.valueOf(item).trim();
                if (!value.isEmpty()) {
                    values.add(value);
                }
            }
        } else if (raw != null) {
            String value = String.valueOf(raw).trim();
            if (!value.isEmpty()) {
                values.add(value);
            }
        }
        return values;
    }

    public static class Value<R extends ConnectRecord<R>> extends JsonDebeziumFlatten<R> {
        @Override
        protected Object operatingValue(R record) {
            return record.value();
        }

        @Override
        protected R newRecord(R record, Object transformedValue) {
            return record.newRecord(
                    record.topic(),
                    record.kafkaPartition(),
                    record.keySchema(),
                    record.key(),
                    null,
                    transformedValue,
                    record.timestamp());
        }
    }

    public static class Key<R extends ConnectRecord<R>> extends JsonDebeziumFlatten<R> {
        @Override
        protected Object operatingValue(R record) {
            return record.key();
        }

        @Override
        protected R newRecord(R record, Object transformedValue) {
            return record.newRecord(
                    record.topic(),
                    record.kafkaPartition(),
                    null,
                    transformedValue,
                    record.valueSchema(),
                    record.value(),
                    record.timestamp());
        }
    }
}
