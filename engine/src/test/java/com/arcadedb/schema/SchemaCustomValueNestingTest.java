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
import com.arcadedb.database.MutableDocument;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.serializer.json.JSONObject;

import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The custom values of a type and of a property, and the default value of a property, are written to {@code schema.json}, which the
 * next open reads back. A value that is nested too many levels is refused when it is set, and a file that already holds one still
 * opens.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SchemaCustomValueNestingTest extends TestHelper {
  // the deepest value accepted, counted in nested maps and lists
  private static final int MAX_DEPTH = 200;

  @Test
  void aTypeCustomValueNestedPastTheLimitIsRefused() {
    final DocumentType type = database.getSchema().createDocumentType("T");
    type.setCustomValue("small", "x");

    assertThatThrownBy(() -> type.setCustomValue("tooDeep", nestedMaps(MAX_DEPTH + 1))).isInstanceOf(SchemaException.class)
        .hasMessageContaining("tooDeep");
    assertThatThrownBy(() -> type.setCustomValue("small", nestedLists(MAX_DEPTH + 1))).isInstanceOf(SchemaException.class);

    assertThat(type.getCustomKeys()).containsExactly("small");
    assertThat(type.getCustomValue("small")).isEqualTo("x");
  }

  @Test
  void aTypeCustomValueAtTheLimitIsKeptAcrossAReopen() {
    database.getSchema().createDocumentType("T").setCustomValue("atLimit", nestedMaps(MAX_DEPTH));
    database.getSchema().createDocumentType("Other");

    reopenDatabase();

    assertThat(database.getSchema().existsType("T")).isTrue();
    assertThat(database.getSchema().existsType("Other")).isTrue();
    assertThat(depthOf(database.getSchema().getType("T").getCustomValue("atLimit"))).isEqualTo(MAX_DEPTH);
  }

  @Test
  void aPropertyCustomValueNestedPastTheLimitIsRefused() {
    final Property property = database.getSchema().createDocumentType("T").createProperty("p", Type.STRING);
    property.setCustomValue("small", "x");

    assertThatThrownBy(() -> property.setCustomValue("tooDeep", nestedMaps(MAX_DEPTH + 1))).isInstanceOf(SchemaException.class)
        .hasMessageContaining("tooDeep");

    assertThat(property.getCustomKeys()).containsExactly("small");
    property.setCustomValue("atLimit", nestedLists(MAX_DEPTH));

    reopenDatabase();

    final Property reloaded = database.getSchema().getType("T").getProperty("p");
    assertThat(reloaded.getCustomValue("small")).isEqualTo("x");
    assertThat(depthOf(reloaded.getCustomValue("atLimit"))).isEqualTo(MAX_DEPTH);
  }

  @Test
  void aPropertyDefaultValueNestedPastTheLimitIsRefused() {
    final Property property = database.getSchema().createDocumentType("T").createProperty("p", Type.MAP);

    assertThatThrownBy(() -> property.setDefaultValue(nestedMaps(MAX_DEPTH + 1))).isInstanceOf(SchemaException.class);

    assertThat(property.getDefaultValue()).isNull();
    reopenDatabase();
    assertThat(database.getSchema().getType("T").getProperty("p").getDefaultValue()).isNull();
  }

  @Test
  void aDocumentWhosePropertyIsNestedAtTheLimitIsRefused() {
    final DocumentType type = database.getSchema().createDocumentType("T");
    database.getSchema().createDocumentType("Holder");

    // written as the JSON of its properties: the document is one more level than the value of its property
    final MutableDocument document = database.newDocument("Holder").set("value", nestedMaps(MAX_DEPTH));

    assertThatThrownBy(() -> type.setCustomValue("document", document)).isInstanceOf(SchemaException.class)
        .hasMessageContaining("document");
    assertThat(type.getCustomKeys()).isEmpty();
  }

  @Test
  void aDocumentThatContainsItselfIsAcceptedAsItIsWrittenAsAReference() {
    final DocumentType type = database.getSchema().createDocumentType("T");
    database.getSchema().createDocumentType("Holder");

    // the JSON of a document met again below itself is its reference, so the value ends
    final MutableDocument document = database.newDocument("Holder");
    final List<Object> members = new ArrayList<>();
    document.set("members", members);
    members.add(document);

    type.setCustomValue("document", document);

    assertThat(type.getCustomKeys()).containsExactly("document");
  }

  @Test
  void aStatementParameterNestedPastTheLimitIsRefused() {
    database.getSchema().createDocumentType("T");

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE T CUSTOM tooDeep = :value", Map.of("value", nestedMaps(250))))
        .hasMessageContaining("tooDeep");

    assertThat(database.getSchema().getType("T").getCustomKeys()).isEmpty();
    reopenDatabase();
    assertThat(database.getSchema().existsType("T")).isTrue();
  }

  /**
   * A file written before the limit existed can hold a value nested further than the JSON reader accepts by default: it opens
   * with its types and its value, whether or not the previous copy holds it too.
   */
  @Test
  void aSchemaFileHoldingAValueNestedPastTheReaderDefaultStillOpens() throws Exception {
    final int depth = 400;
    database.getSchema().createDocumentType("T").setCustomValue("k", "v");
    database.getSchema().createDocumentType("Other");
    database.close();

    final File schemaFile = new File(getDatabasePath(), LocalSchema.SCHEMA_FILE_NAME);
    final File previousFile = new File(getDatabasePath(), LocalSchema.SCHEMA_PREV_FILE_NAME);
    final String original = Files.readString(schemaFile.toPath(), StandardCharsets.UTF_8);
    assertThat(original).contains("\"custom\":{\"k\":\"v\"}");

    final String nested = "{\"a\":".repeat(depth) + "1" + "}".repeat(depth);
    final String edited = original.replace("\"custom\":{\"k\":\"v\"}", "\"custom\":{\"k\":" + nested + "}");
    assertThat(edited).isNotEqualTo(original);
    Files.writeString(schemaFile.toPath(), edited, StandardCharsets.UTF_8);
    Files.writeString(previousFile.toPath(), edited, StandardCharsets.UTF_8);

    database = factory.open();

    assertThat(database.getSchema().existsType("T")).isTrue();
    assertThat(database.getSchema().existsType("Other")).isTrue();
    assertThat(depthOf(database.getSchema().getType("T").getCustomValue("k"), "a")).isEqualTo(depth);

    // the next save writes it back, and the file still opens
    database.getSchema().createDocumentType("Later");
    reopenDatabase();
    assertThat(database.getSchema().existsType("Later")).isTrue();
    assertThat(depthOf(database.getSchema().getType("T").getCustomValue("k"), "a")).isEqualTo(depth);
  }

  /**
   * The reader of the schema document has a nesting limit of its own, and a schema file read by anything else (a tool, an older
   * engine) has the default one: the value limit leaves room for the levels the schema itself adds.
   */
  @Test
  void aValueAtTheLimitLeavesTheFileReadableByTheDefaultReader() throws Exception {
    final DocumentType type = database.getSchema().createDocumentType("T");
    type.setCustomValue("atLimit", nestedMaps(MAX_DEPTH));
    type.createProperty("p", Type.STRING).setCustomValue("atLimit", nestedLists(MAX_DEPTH));

    final String content = Files.readString(new File(getDatabasePath(), LocalSchema.SCHEMA_FILE_NAME).toPath(), StandardCharsets.UTF_8);
    final JSONObject root = new JSONObject(content);

    assertThat(root.getJSONObject("types").getJSONObject("T").getJSONObject("custom").has("atLimit")).isTrue();
  }

  private static Object nestedMaps(final int depth) {
    Object value = "leaf";
    for (int i = 0; i < depth; i++) {
      final Map<String, Object> level = new LinkedHashMap<>();
      level.put("k", value);
      value = level;
    }
    return value;
  }

  private static Object nestedLists(final int depth) {
    Object value = "leaf";
    for (int i = 0; i < depth; i++) {
      final List<Object> level = new ArrayList<>();
      level.add(value);
      value = level;
    }
    return value;
  }

  private static int depthOf(final Object value) {
    return depthOf(value, "k");
  }

  private static int depthOf(final Object value, final String key) {
    int depth = 0;
    Object current = value;
    while (true) {
      if (current instanceof Map<?, ?> map)
        current = map.get(key);
      else if (current instanceof List<?> list && !list.isEmpty())
        current = list.getFirst();
      else
        return depth;
      ++depth;
    }
  }
}
