/*
 * Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FileUtils;

import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The size limit of the values kept in the schema: custom values and defaults.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SchemaValueSizeTest extends TestHelper {
  private static final int    MAX   = SchemaValueSize.MAX_SIZE;
  private static final String LARGE = "x".repeat(MAX + 1);

  @Test
  void theSizeIsTheOneOfTheJsonForm() {
    final Object[] values = { "text", "quoted \" and \\ and / and <>&='", "tab\tline\nreturn\rback\bfeed\f", "\u0001\u001f\u007f", "\u00e8\u20ac",
        "\uD83D\uDE00", "\u2028\u2029", "", 42, -1234567890123L, 1.5D, List.of(1, "a\"b", Map.of("k", "v")), Map.of("a", List.of("\u20ac")) };
    for (final Object value : values)
      assertThat(SchemaValueSize.of(value)).as("size of %s", value).isEqualTo(jsonSize(value));
    assertThat(SchemaValueSize.of((Object) null)).isZero();
    assertThat(SchemaValueSize.ofEntry("key", null)).isZero();
    // the quoted key, the colon and the comma
    assertThat(SchemaValueSize.ofEntry("key", "v")).isEqualTo(5 + 2 + 3);
  }

  @Test
  void aCustomValueOverTheLimitIsRefusedAndChangesNothing() {
    final DocumentType type = database.getSchema().createDocumentType("Doc");
    final Property property = type.createProperty("name", Type.STRING);
    type.setCustomValue("k", "before");
    property.setCustomValue("k", "before");

    assertThatThrownBy(() -> type.setCustomValue("k", LARGE)).isInstanceOf(SchemaException.class).hasMessageContaining("'k'")
        .hasMessageContaining("type 'Doc'").hasMessageContaining(String.valueOf(MAX));
    assertThatThrownBy(() -> property.setCustomValue("k", LARGE)).isInstanceOf(SchemaException.class).hasMessageContaining("'Doc.name'");
    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE Doc CUSTOM k = '" + LARGE + "'")).isInstanceOf(SchemaException.class);
    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY Doc.name CUSTOM k = '" + LARGE + "'")).isInstanceOf(
        SchemaException.class);
    // the key counts as the value does
    assertThatThrownBy(() -> type.setCustomValue(LARGE, 1)).isInstanceOf(SchemaException.class);
    // and so does what a collection holds
    assertThatThrownBy(() -> type.setCustomValue("k", List.of(LARGE))).isInstanceOf(SchemaException.class);

    assertThat(type.getCustomValue("k")).isEqualTo("before");
    assertThat(property.getCustomValue("k")).isEqualTo("before");
    assertThat(type.getCustomKeys()).containsExactly("k");

    type.setCustomValue("k", "x".repeat(MAX - 100));
    assertThat((String) type.getCustomValue("k")).hasSize(MAX - 100);
  }

  @Test
  void aDefaultValueOverTheLimitIsRefusedAndChangesNothing() {
    final Property property = database.getSchema().createDocumentType("Doc").createProperty("name", Type.STRING);
    property.setDefaultValue("'before'");

    assertThatThrownBy(() -> property.setDefaultValue("'" + LARGE + "'")).isInstanceOf(SchemaException.class).hasMessageContaining("'Doc.name'");
    assertThat(property.getDefaultValue()).isEqualTo("before");
  }

  @Test
  void aLargerValueTheSchemaHoldsIsLoadedAndCanOnlyShrink() throws Exception {
    final DocumentType type = database.getSchema().createDocumentType("Doc");
    final Property property = type.createProperty("name", Type.STRING);
    type.setCustomValue("k", "marker");
    property.setCustomValue("k", "marker");
    property.setDefaultValue("'marker'");
    final File schemaFile = new File(database.getDatabasePath(), LocalSchema.SCHEMA_FILE_NAME);
    database.close();

    final String stored = "x".repeat(MAX + 1000);
    final String document = FileUtils.readFileAsString(schemaFile);
    assertThat(document.split("marker", -1)).hasSize(4);
    FileUtils.writeFile(schemaFile, document.replace("marker", stored));
    database = factory.open();

    final DocumentType loaded = database.getSchema().getType("Doc");
    assertThat(loaded.getCustomValue("k")).isEqualTo(stored);
    assertThat(loaded.getProperty("name").getCustomValue("k")).isEqualTo(stored);
    assertThat(loaded.getProperty("name").getDefaultValue()).isEqualTo(stored);

    assertThatThrownBy(() -> loaded.setCustomValue("k", stored + "x")).isInstanceOf(SchemaException.class);
    assertThatThrownBy(() -> loaded.getProperty("name").setCustomValue("k", stored + "x")).isInstanceOf(SchemaException.class);

    // The steps of a statement that ends refused are taken back, the value it replaced included
    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE Doc CUSTOM k = 'small', SUPERTYPE +Missing")).isInstanceOf(
        RuntimeException.class);
    assertThat(loaded.getCustomValue("k")).isEqualTo(stored);

    // A constraint drops the property and creates it again with its values: refused before the drop
    assertThatThrownBy(() -> ((LocalProperty) loaded.getProperty("name")).requireValuesCanBeSetAgain()).isInstanceOf(SchemaException.class);

    final String smaller = "x".repeat(MAX + 10);
    assertThatCode(() -> loaded.setCustomValue("k", smaller)).doesNotThrowAnyException();
    loaded.getProperty("name").setCustomValue("k", smaller);
    loaded.getProperty("name").setDefaultValue("'small'");
    loaded.getProperty("name").setCustomValue("k", null);
    assertThatCode(() -> ((LocalProperty) loaded.getProperty("name")).requireValuesCanBeSetAgain()).doesNotThrowAnyException();
    assertThat(loaded.getCustomValue("k")).isEqualTo(smaller);
  }

  @Test
  void theGrowthOfSeveralCustomValuesCountsWhatTheyReplace() {
    final Map<String, Object> values = new HashMap<>();
    values.put("a", "123456");
    values.put("b", null);
    assertThat(AbstractProperty.growthOfCustomValues(Map.of("a", "12", "b", "12"), values)).isEqualTo(
        4 - SchemaValueSize.ofEntry("b", "12"));
  }

  private static long jsonSize(final Object value) {
    return new JSONObject().put("v", value).toString().getBytes(StandardCharsets.UTF_8).length - "{\"v\":}".length();
  }
}
