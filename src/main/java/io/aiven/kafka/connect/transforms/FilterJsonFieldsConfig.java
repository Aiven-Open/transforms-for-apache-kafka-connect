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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.transforms.field.FieldSyntaxVersion;

/**
 * Configuration of {@link FilterJsonFields}.
 */
public class FilterJsonFieldsConfig extends AbstractConfig {

    public static final String FIELD_NAME_CONFIG = "field.name";
    private static final String FIELD_NAME_DOC =
            "The string field that holds a JSON object, using the field path syntax selected by '"
                    + FieldSyntaxVersion.FIELD_SYNTAX_VERSION_CONFIG + "'.";

    public static final String INCLUDE_CONFIG = "include";
    private static final String INCLUDE_DOC =
            "A comma-separated list of the JSON keys to keep. A dot-separated path keeps a nested key "
                    + "(e.g. 'a.b'); a key that itself contains a dot can be wrapped in backticks.";

    public static final String ON_INVALID_JSON_CONFIG = "on.invalid.json";
    private static final String ON_INVALID_JSON_DOC =
            "What to do when the field does not hold valid JSON: 'pass' leaves the record unchanged, "
                    + "'fail' throws an exception.";
    public static final String ON_INVALID_JSON_PASS = "pass";
    public static final String ON_INVALID_JSON_FAIL = "fail";

    FilterJsonFieldsConfig(final Map<?, ?> originals) {
        super(config(), originals);
    }

    static ConfigDef config() {
        final ConfigDef configDef = new ConfigDef()
                .define(
                        FIELD_NAME_CONFIG,
                        ConfigDef.Type.STRING,
                        ConfigDef.NO_DEFAULT_VALUE,
                        new ConfigDef.NonEmptyString(),
                        ConfigDef.Importance.HIGH,
                        FIELD_NAME_DOC)
                .define(
                        INCLUDE_CONFIG,
                        ConfigDef.Type.LIST,
                        ConfigDef.NO_DEFAULT_VALUE,
                        ConfigDef.LambdaValidator.with(
                            (name, value) -> {
                                if (((List<?>) value).isEmpty()) {
                                    throw new ConfigException(name, value, "At least one key is required");
                                }
                            },
                            () -> "non-empty list"),
                        ConfigDef.Importance.HIGH,
                        INCLUDE_DOC)
                .define(
                        ON_INVALID_JSON_CONFIG,
                        ConfigDef.Type.STRING,
                        ON_INVALID_JSON_PASS,
                        ConfigDef.CaseInsensitiveValidString.in(ON_INVALID_JSON_PASS, ON_INVALID_JSON_FAIL),
                        ConfigDef.Importance.LOW,
                        ON_INVALID_JSON_DOC);
        return FieldSyntaxVersion.appendConfigTo(configDef);
    }

    /**
     * The steps leading to the field: a single one with {@code V1}, one per nesting level with {@code V2}.
     */
    final List<String> fieldPath() {
        final String fieldName = getString(FIELD_NAME_CONFIG);
        if (FieldSyntaxVersion.fromConfig(this) == FieldSyntaxVersion.V1) {
            return List.of(fieldName);
        }
        return parsePath(FIELD_NAME_CONFIG, fieldName);
    }

    final List<List<String>> includePaths() {
        return getList(INCLUDE_CONFIG).stream()
                .map(path -> parsePath(INCLUDE_CONFIG, path))
                .collect(Collectors.toList());
    }

    final boolean failOnInvalidJson() {
        return ON_INVALID_JSON_FAIL.equalsIgnoreCase(getString(ON_INVALID_JSON_CONFIG));
    }

    /**
     * Splits a path into steps with the rules of Kafka Connect's field syntax V2: a step that starts with
     * a backtick runs until a backtick that is followed by a dot or ends the path, and a backslash
     * escapes such a backtick. Unlike Kafka Connect, empty steps are rejected.
     */
    private static List<String> parsePath(final String configName, final String path) {
        final List<String> steps = new ArrayList<>();
        int position = 0;
        while (position >= 0) {
            final int dot;
            if (path.startsWith("`", position)) {
                final int closing = appendWrappedStep(configName, path, position, steps);
                dot = closing == path.length() - 1 ? -1 : closing + 1;
            } else {
                dot = path.indexOf('.', position);
                steps.add(dot < 0 ? path.substring(position) : path.substring(position, dot));
            }
            position = dot < 0 ? -1 : dot + 1;
        }
        if (steps.contains("")) {
            throw new ConfigException(configName, path, "Invalid path");
        }
        return steps;
    }

    /**
     * Adds the backtick-wrapped step that opens at {@code opening} and returns the index of its closing backtick.
     */
    private static int appendWrappedStep(
            final String configName, final String path, final int opening, final List<String> steps) {
        final StringBuilder step = new StringBuilder();
        int pending = opening + 1;
        int search = pending;
        while (true) {
            final int backtick = path.indexOf('`', search);
            if (backtick < 0) {
                throw new ConfigException(configName, path, "Invalid path: incomplete backtick pair");
            }
            search = backtick + 1;
            final boolean last = backtick == path.length() - 1;
            if (!last && path.charAt(backtick + 1) != '.') {
                // A backtick inside the name.
                continue;
            }
            if (path.charAt(backtick - 1) != '\\') {
                steps.add(step.append(path, pending, backtick).toString());
                return backtick;
            }
            if (last) {
                throw new ConfigException(configName, path, "Invalid path: incomplete backtick pair");
            }
            step.append(path, pending, backtick - 1).append('`');
            pending = search;
        }
    }
}
