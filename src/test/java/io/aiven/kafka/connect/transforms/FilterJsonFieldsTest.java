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

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.transforms.field.FieldSyntaxVersion;
import org.apache.kafka.connect.transforms.field.SingleFieldPath;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FilterJsonFieldsTest {

    private static final Schema AFTER_SCHEMA = SchemaBuilder.struct()
            .field("id", Schema.INT64_SCHEMA)
            .field("state", Schema.OPTIONAL_STRING_SCHEMA)
            .optional()
            .build();
    private static final Schema ENVELOPE_SCHEMA = SchemaBuilder.struct()
            .field("op", Schema.STRING_SCHEMA)
            .field("after", AFTER_SCHEMA)
            .build();

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        // include | input | expected
        "a | {\"a\":1,\"b\":2} | {\"a\":1}",
        "a,b | {\"a\":1,\"b\":\"x\",\"c\":[1]} | {\"a\":1,\"b\":\"x\"}",
        "a.b | {\"a\":{\"b\":true,\"c\":2},\"d\":3} | {\"a\":{\"b\":true}}",
        "a.b,a.c | {\"a\":{\"b\":1,\"c\":2,\"d\":3}} | {\"a\":{\"b\":1,\"c\":2}}",
        "a,a.b | {\"a\":{\"b\":1,\"c\":2}} | {\"a\":{\"b\":1,\"c\":2}}",
        "a.b,a | {\"a\":{\"b\":1,\"c\":2}} | {\"a\":{\"b\":1,\"c\":2}}",
        "b,a | {\"a\":1,\"b\":2} | {\"a\":1,\"b\":2}",
        "a.c,b,a.b | {\"a\":{\"b\":1,\"c\":2},\"b\":3} | {\"a\":{\"b\":1,\"c\":2},\"b\":3}",
        "a.b | {\"a\":{\"c\":2},\"d\":3} | {}",
        "a.b | {\"a\":[{\"b\":1}]} | {}",
        "`a.b` | {\"a.b\":1,\"a\":{\"b\":2}} | {\"a.b\":1}",
        "a.`b.c` | {\"a\":{\"b.c\":1,\"b\":{\"c\":2}}} | {\"a\":{\"b.c\":1}}",
        "a.`b\\`.c` | {\"a\":{\"b`.c\":1,\"b\":2}} | {\"a\":{\"b`.c\":1}}",
        "missing | {\"a\":1} | {}",
        "a.b | {\"a\":1} | {}",
        "a | {\"a\":null,\"b\":1} | {\"a\":null}",
        "a | {\"a\":1.50,\"b\":1} | {\"a\":1.50}",
        "a | {\"a\":12345678901234567890,\"b\":1} | {\"a\":12345678901234567890}",
    })
    void keepsOnlyIncludedKeys(final String include, final String input, final String expected) {
        final var transform = configure(Map.of("field.name", "state", "include", include));

        final var actual = transform.apply(valueRecord(null, Map.of("state", input, "other", 1)));

        assertThat(actual.value()).isEqualTo(Map.of("state", expected, "other", 1));
    }

    @Test
    void filtersNestedFieldOfStruct() {
        final var transform = configure(
                Map.of("field.name", "after.state", "field.syntax.version", "V2", "include", "a"));
        final Struct after = new Struct(AFTER_SCHEMA).put("id", 7L).put("state", "{\"a\":1,\"b\":2}");
        final Struct envelope = new Struct(ENVELOPE_SCHEMA).put("op", "u").put("after", after);

        final var actual = transform.apply(valueRecord(ENVELOPE_SCHEMA, envelope));

        assertThat(actual.valueSchema()).isSameAs(ENVELOPE_SCHEMA);
        assertThat(actual.value()).isEqualTo(new Struct(ENVELOPE_SCHEMA)
                .put("op", "u")
                .put("after", new Struct(AFTER_SCHEMA).put("id", 7L).put("state", "{\"a\":1}")));
        assertThat(after.get("state")).isEqualTo("{\"a\":1,\"b\":2}");
    }

    @Test
    void filtersNestedFieldOfMap() {
        final var transform = configure(
                Map.of("field.name", "after.state", "field.syntax.version", "V2", "include", "a"));
        final Map<String, Object> envelope = Map.of("op", "u", "after", Map.of("state", "{\"a\":1,\"b\":2}"));

        final var actual = transform.apply(valueRecord(null, envelope));

        assertThat(actual.value()).isEqualTo(Map.of("op", "u", "after", Map.of("state", "{\"a\":1}")));
    }

    @Test
    void syntaxV1TreatsDottedNameAsSingleField() {
        final var transform = configure(Map.of("field.name", "after.state", "include", "a"));

        final var actual = transform.apply(valueRecord(null, Map.of("after.state", "{\"a\":1,\"b\":2}")));

        assertThat(actual.value()).isEqualTo(Map.of("after.state", "{\"a\":1}"));
    }

    @Test
    void filtersKey() {
        final FilterJsonFields<SourceRecord> transform = new FilterJsonFields.Key<>();
        transform.configure(Map.of("field.name", "state", "include", "a"));
        final var record = new SourceRecord(
                null, null, "topic", null, Map.of("state", "{\"a\":1,\"b\":2}"), null, "value");

        final var actual = transform.apply(record);

        assertThat(actual.key()).isEqualTo(Map.of("state", "{\"a\":1}"));
        assertThat(actual.value()).isEqualTo("value");
    }

    @Test
    void filtersStructKey() {
        final FilterJsonFields<SourceRecord> transform = new FilterJsonFields.Key<>();
        transform.configure(Map.of("field.name", "state", "include", "a"));
        final Struct key = new Struct(AFTER_SCHEMA).put("id", 7L).put("state", "{\"a\":1,\"b\":2}");
        final var record = new SourceRecord(null, null, "topic", AFTER_SCHEMA, key, null, "value");

        final var actual = transform.apply(record);

        assertThat(actual.keySchema()).isSameAs(AFTER_SCHEMA);
        assertThat(actual.key()).isEqualTo(new Struct(AFTER_SCHEMA).put("id", 7L).put("state", "{\"a\":1}"));
        assertThat(actual.value()).isEqualTo("value");
    }

    @Test
    void passesThroughNullKey() {
        final FilterJsonFields<SourceRecord> transform = new FilterJsonFields.Key<>();
        transform.configure(Map.of("field.name", "state", "include", "a"));
        final var record = new SourceRecord(null, null, "topic", null, null, null, "value");

        assertThat(transform.apply(record)).isSameAs(record);
    }

    @Test
    @SuppressWarnings("unchecked")
    void keepsOrderOfMapEntries() {
        final var transform = configure(Map.of("field.name", "state", "include", "a"));
        final Map<String, Object> value = new LinkedHashMap<>();
        value.put("z", 1);
        value.put("state", "{\"a\":1,\"b\":2}");
        value.put("m", 2);
        value.put("b", 3);

        final var actual = transform.apply(valueRecord(null, value));

        assertThat(((Map<String, Object>) actual.value()).keySet()).containsExactly("z", "state", "m", "b");
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "a.b", "`a.b`", "a.`b.c`", "`a.b`.c", "a.`b\\`.c`", "a.b`c", "a`.b", "`a`b`.c", "a.`b`", "a.`b\\`c`"
    })
    @SuppressWarnings("unchecked")
    void syntaxV2SplitsFieldNameLikeKafka(final String fieldName) {
        final List<String> steps = new FilterJsonFieldsConfig(
                Map.of("field.name", fieldName, "field.syntax.version", "V2", "include", "a")).fieldPath();
        Object nested = "found";
        for (int i = steps.size() - 1; i >= 0; i--) {
            nested = Map.of(steps.get(i), nested);
        }

        final var kafkaPath = new SingleFieldPath(fieldName, FieldSyntaxVersion.V2);

        assertThat(kafkaPath.valueFrom((Map<String, Object>) nested)).isEqualTo("found");
    }

    @Test
    void passesThroughTombstone() {
        final var transform = configure(Map.of("field.name", "state", "include", "a"));
        final var record = valueRecord(null, null);

        assertThat(transform.apply(record)).isSameAs(record);
    }

    @Test
    void keepsUnsetSiblingsWithDefaultUnset() {
        final Schema schema = SchemaBuilder.struct()
                .field("state", Schema.OPTIONAL_STRING_SCHEMA)
                .field("optionalWithDefault", SchemaBuilder.string().optional().defaultValue("default").build())
                .field("requiredWithDefault", SchemaBuilder.string().defaultValue("default").build())
                .build();
        final var transform = configure(Map.of("field.name", "state", "include", "a"));
        final var record = valueRecord(schema, new Struct(schema).put("state", "{\"a\":1,\"b\":2}"));

        final Struct result = (Struct) transform.apply(record).value();

        assertThat(result.getWithoutDefault("state")).isEqualTo("{\"a\":1}");
        assertThat(result.getWithoutDefault("optionalWithDefault")).isNull();
        assertThat(result.getWithoutDefault("requiredWithDefault")).isNull();
    }

    @Test
    void passesThroughNullFieldWithJsonDefault() {
        final Schema schema = SchemaBuilder.struct()
                .field("state", SchemaBuilder.string().optional().defaultValue("{\"a\":1,\"b\":2}").build())
                .build();
        final var transform = configure(Map.of("field.name", "state", "include", "a"));
        final var record = valueRecord(schema, new Struct(schema));

        assertThat(transform.apply(record)).isSameAs(record);
    }

    @Test
    void passesThroughStructWithNullParent() {
        final var transform = configure(
                Map.of("field.name", "after.state", "field.syntax.version", "V2", "include", "a"));
        final var record = valueRecord(ENVELOPE_SCHEMA, new Struct(ENVELOPE_SCHEMA).put("op", "d"));

        assertThat(transform.apply(record)).isSameAs(record);
    }

    @Test
    void passesThroughStructWithoutField() {
        final var transform = configure(Map.of("field.name", "unknown", "include", "a"));
        final var record = valueRecord(ENVELOPE_SCHEMA, new Struct(ENVELOPE_SCHEMA).put("op", "d"));

        assertThat(transform.apply(record)).isSameAs(record);
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "not json", "", "[1,2]", "\"text\"", "5", "null", "{\"a\":1} garbage", "{\"a\":1}{\"a\":2}"
    })
    void passesThroughStringThatIsNotJsonObject(final String content) {
        final var transform = configure(Map.of("field.name", "state", "include", "a"));
        final var record = valueRecord(null, Map.of("state", content));

        assertThat(transform.apply(record)).isSameAs(record);
    }

    @Test
    void passesThroughNonStringField() {
        final var transform = configure(Map.of("field.name", "state", "include", "a"));
        final Map<String, Object> value = new HashMap<>();
        value.put("state", 5);
        value.put("missing", null);
        final var record = valueRecord(null, value);

        assertThat(transform.apply(record)).isSameAs(record);
    }

    @Test
    void passesThroughValueThatIsNotStructOrMap() {
        final var transform = configure(Map.of("field.name", "state", "include", "a"));
        final var record = valueRecord(Schema.STRING_SCHEMA, "{\"state\":\"{}\"}");

        assertThat(transform.apply(record)).isSameAs(record);
    }

    @ParameterizedTest
    @ValueSource(strings = {"not json", "", "   ", "{\"a\":1", "{\"a\":1} garbage", "{\"a\":1}{\"a\":2}"})
    void failsOnInvalidJsonWhenConfigured(final String content) {
        final var transform = configure(
                Map.of("field.name", "state", "include", "a", "on.invalid.json", "fail"));
        final var record = valueRecord(null, Map.of("state", content));

        assertThatThrownBy(() -> transform.apply(record))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("state");
    }

    @ParameterizedTest
    @ValueSource(strings = {"FAIL", "Fail"})
    void acceptsOnInvalidJsonInAnyCase(final String onInvalidJson) {
        final var transform = configure(
                Map.of("field.name", "state", "include", "a", "on.invalid.json", onInvalidJson));
        final var record = valueRecord(null, Map.of("state", "not json"));

        assertThatThrownBy(() -> transform.apply(record)).isInstanceOf(DataException.class);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        // field.name | field.syntax.version | include | on.invalid.json
        "'' | V1 | a | pass",
        "a..b | V2 | a | pass",
        "`a | V2 | a | pass",
        "a.`b`c | V2 | a | pass",
        "a.`b\\` | V2 | a | pass",
        "state | V1 | a..b | pass",
        "state | V1 | a. | pass",
        "state | V1 | `a | pass",
        "state | V1 | '' | pass",
        "state | V1 | ' ' | pass",
        "state | V1 | a | ignore",
    })
    void rejectsInvalidConfig(
            final String fieldName, final String syntaxVersion, final String include, final String onInvalidJson) {
        final Map<String, String> settings = Map.of(
                "field.name", fieldName,
                "field.syntax.version", syntaxVersion,
                "include", include,
                "on.invalid.json", onInvalidJson);

        assertThatThrownBy(() -> configure(settings)).isInstanceOf(ConfigException.class);
    }

    @Test
    void requiresFieldNameAndInclude() {
        assertThatThrownBy(() -> configure(Map.of("include", "a"))).isInstanceOf(ConfigException.class);
        assertThatThrownBy(() -> configure(Map.of("field.name", "state"))).isInstanceOf(ConfigException.class);
    }

    private static FilterJsonFields<SourceRecord> configure(final Map<String, String> settings) {
        final FilterJsonFields<SourceRecord> transform = new FilterJsonFields.Value<>();
        transform.configure(settings);
        return transform;
    }

    private static SourceRecord valueRecord(final Schema schema, final Object value) {
        return new SourceRecord(null, null, "topic", schema, value);
    }
}
