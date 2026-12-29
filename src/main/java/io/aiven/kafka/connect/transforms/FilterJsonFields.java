/*
 * Copyright 2026 Aiven Oy
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.aiven.kafka.connect.transforms;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.transforms.Transformation;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.cfg.JsonNodeFeature;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Keeps only the configured keys of a JSON object stored in a string field.
 *
 * <p>The field stays a string, so the record schema does not change. Records where the field cannot
 * be reached, is not a string or does not hold a JSON object are left unchanged.
 *
 * @param <R> ConnectRecord
 */
public abstract class FilterJsonFields<R extends ConnectRecord<R>> implements Transformation<R> {

    private static final Logger LOGGER = LoggerFactory.getLogger(FilterJsonFields.class);

    // Keep the exact value of numbers: no double rounding, no stripped trailing zeros.
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            // Content after the first JSON value makes the whole string invalid instead of being dropped.
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .configure(JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES, false);

    private List<String> fieldPath;
    private Selection selection;
    private boolean failOnInvalidJson;

    protected abstract SchemaAndValue getSchemaAndValue(final R record);

    protected abstract R createNewRecord(final R record, final Schema newSchema, final Object newValue);

    @Override
    public ConfigDef config() {
        return FilterJsonFieldsConfig.config();
    }

    @Override
    public void configure(final Map<String, ?> settings) {
        final FilterJsonFieldsConfig config = new FilterJsonFieldsConfig(settings);
        this.fieldPath = config.fieldPath();
        this.selection = new Selection();
        config.includePaths().forEach(selection::add);
        this.failOnInvalidJson = config.failOnInvalidJson();
    }

    @Override
    public R apply(final R record) {
        final SchemaAndValue schemaAndValue = getSchemaAndValue(record);
        final Object newValue = update(schemaAndValue.value(), 0);
        if (newValue == schemaAndValue.value()) {
            return record;
        }
        return createNewRecord(record, schemaAndValue.schema(), newValue);
    }

    /**
     * Follows the field path from {@code step} inside {@code container} and returns a copy of the
     * container with the filtered JSON, or the same instance when there is nothing to change.
     */
    @SuppressWarnings("unchecked")
    private Object update(final Object container, final int step) {
        if (step == fieldPath.size()) {
            return container instanceof String ? filterJson((String) container) : container;
        }
        final String name = fieldPath.get(step);
        if (container instanceof Struct) {
            final Struct struct = (Struct) container;
            final Field field = struct.schema().field(name);
            if (field == null) {
                return container;
            }
            // Read the stored values, not the schema defaults Struct.get would substitute for nulls.
            final Object child = struct.getWithoutDefault(name);
            final Object newChild = update(child, step + 1);
            if (newChild == child) {
                return container;
            }
            final Struct newStruct = new Struct(struct.schema());
            for (final Field other : struct.schema().fields()) {
                final Object value = struct.getWithoutDefault(other.name());
                // A null slot stays unset: putting null is rejected for a required field with a default.
                if (value != null) {
                    newStruct.put(other, value);
                }
            }
            newStruct.put(field, newChild);
            return newStruct;
        }
        if (container instanceof Map) {
            final Map<String, Object> map = (Map<String, Object>) container;
            final Object child = map.get(name);
            final Object newChild = update(child, step + 1);
            if (newChild == child) {
                return container;
            }
            final Map<String, Object> newMap = new LinkedHashMap<>(map);
            newMap.put(name, newChild);
            return newMap;
        }
        return container;
    }

    private String filterJson(final String json) {
        final JsonNode parsed;
        try {
            parsed = MAPPER.readTree(json);
        } catch (final JsonProcessingException e) {
            return invalidJson(json, e);
        }
        // An empty or whitespace-only string has no JSON content: readTree returns a missing node for it.
        if (parsed == null || parsed.isMissingNode()) {
            return invalidJson(json, null);
        }
        if (!parsed.isObject()) {
            return json;
        }
        return filter(parsed, selection).toString();
    }

    private String invalidJson(final String json, final JsonProcessingException cause) {
        if (failOnInvalidJson) {
            throw new DataException("Field " + String.join(".", fieldPath) + " does not hold valid JSON", cause);
        }
        LOGGER.debug("{} does not hold valid JSON, leaving the record unchanged", fieldPath, cause);
        return json;
    }

    /**
     * Copies the selected keys of {@code source}, in the order they have there.
     */
    private static ObjectNode filter(final JsonNode source, final Selection selection) {
        final ObjectNode target = MAPPER.createObjectNode();
        source.fields().forEachRemaining(entry -> {
            final Selection selected = selection.children.get(entry.getKey());
            if (selected == null) {
                return;
            }
            if (selected.whole) {
                target.set(entry.getKey(), entry.getValue());
            } else if (entry.getValue().isObject()) {
                final ObjectNode nested = filter(entry.getValue(), selected);
                if (!nested.isEmpty()) {
                    target.set(entry.getKey(), nested);
                }
            }
        });
        return target;
    }

    /**
     * The included paths as a tree: a key is either kept whole or narrowed down to some of its nested keys.
     */
    private static final class Selection {
        private final Map<String, Selection> children = new HashMap<>();
        private boolean whole;

        private void add(final List<String> path) {
            Selection current = this;
            for (final String key : path) {
                current = current.children.computeIfAbsent(key, ignored -> new Selection());
            }
            current.whole = true;
        }
    }

    @Override
    public void close() {
        // no-op
    }

    /**
     * Record key transform implementation.
     * @param <R> ConnectRecord
     */
    public static class Key<R extends ConnectRecord<R>> extends FilterJsonFields<R> {
        @Override
        protected SchemaAndValue getSchemaAndValue(final R record) {
            return new SchemaAndValue(record.keySchema(), record.key());
        }

        @Override
        protected R createNewRecord(final R record, final Schema newSchema, final Object newValue) {
            return record.newRecord(
                    record.topic(),
                    record.kafkaPartition(),
                    newSchema,
                    newValue,
                    record.valueSchema(),
                    record.value(),
                    record.timestamp(),
                    record.headers()
            );
        }
    }

    /**
     * Record value transform implementation.
     * @param <R> ConnectRecord
     */
    public static class Value<R extends ConnectRecord<R>> extends FilterJsonFields<R> {
        @Override
        protected SchemaAndValue getSchemaAndValue(final R record) {
            return new SchemaAndValue(record.valueSchema(), record.value());
        }

        @Override
        protected R createNewRecord(final R record, final Schema newSchema, final Object newValue) {
            return record.newRecord(
                    record.topic(),
                    record.kafkaPartition(),
                    record.keySchema(),
                    record.key(),
                    newSchema,
                    newValue,
                    record.timestamp(),
                    record.headers()
            );
        }
    }
}
