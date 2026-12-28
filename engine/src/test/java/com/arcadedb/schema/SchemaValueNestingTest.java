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

import com.arcadedb.exception.SchemaException;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The nesting limit of the values kept in the schema, and the reader of the schema document.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SchemaValueNestingTest {
  private static final int MAX_DEPTH = SchemaValueNesting.MAX_DEPTH;

  @Test
  void scalarsAndFlatValuesAreAccepted() {
    assertThat(SchemaValueNesting.isTooDeep(null)).isFalse();
    assertThat(SchemaValueNesting.isTooDeep("text")).isFalse();
    assertThat(SchemaValueNesting.isTooDeep(42)).isFalse();
    assertThat(SchemaValueNesting.isTooDeep(true)).isFalse();
    assertThat(SchemaValueNesting.isTooDeep(new int[] { 1, 2, 3 })).isFalse();
    assertThat(SchemaValueNesting.isTooDeep(Map.of("a", 1, "b", List.of("x", "y")))).isFalse();
    assertThat(SchemaValueNesting.isTooDeep(new Object[] { "a", List.of(1) })).isFalse();
  }

  @Test
  void theLimitIsInclusive() {
    assertThat(SchemaValueNesting.isTooDeep(nested(MAX_DEPTH, false))).isFalse();
    assertThat(SchemaValueNesting.isTooDeep(nested(MAX_DEPTH + 1, false))).isTrue();
    assertThat(SchemaValueNesting.isTooDeep(nested(MAX_DEPTH, true))).isFalse();
    assertThat(SchemaValueNesting.isTooDeep(nested(MAX_DEPTH + 1, true))).isTrue();
  }

  @Test
  void aPrimitiveArrayCountsAsALevel() {
    assertThat(SchemaValueNesting.isTooDeep(new long[] { 1, 2 })).isFalse();
    assertThat(SchemaValueNesting.isTooDeep(nested(MAX_DEPTH - 1, false, new int[] { 1 }))).isFalse();
    assertThat(SchemaValueNesting.isTooDeep(nested(MAX_DEPTH, false, new int[] { 1 }))).isTrue();
    assertThat(SchemaValueNesting.isTooDeep(nested(MAX_DEPTH, true, new byte[] { 1 }))).isTrue();
  }

  @Test
  void aValueFarPastTheLimitIsAnsweredWithoutRecursingToItsEnd() {
    assertThat(SchemaValueNesting.isTooDeep(nested(200_000, false))).isTrue();
    assertThat(SchemaValueNesting.isTooDeep(nested(200_000, true))).isTrue();
  }

  @Test
  void aValueNestedThroughArraysAndJsonDocumentsIsCounted() {
    Object value = "leaf";
    for (int i = 0; i < MAX_DEPTH + 1; i++)
      value = new Object[] { value };
    assertThat(SchemaValueNesting.isTooDeep(value)).isTrue();

    JSONObject json = new JSONObject().put("leaf", 1);
    for (int i = 0; i < MAX_DEPTH; i++)
      json = new JSONObject().put("k", json);
    assertThat(SchemaValueNesting.isTooDeep(json)).isTrue();

    JSONObject shallow = new JSONObject().put("leaf", 1);
    for (int i = 0; i < MAX_DEPTH - 1; i++)
      shallow = new JSONObject().put("k", shallow);
    assertThat(SchemaValueNesting.isTooDeep(shallow)).isFalse();
  }

  @Test
  void aValueThatContainsItselfIsTooDeep() {
    final Map<String, Object> map = new HashMap<>();
    map.put("a", 1);
    map.put("self", map);
    map.put("again", map);
    assertThat(SchemaValueNesting.isTooDeep(map)).isTrue();

    final List<Object> list = new ArrayList<>();
    list.add(list);
    assertThat(SchemaValueNesting.isTooDeep(list)).isTrue();
  }

  @Test
  void aValueHeldTwiceIsNotAValueThatContainsItself() {
    final Map<String, Object> shared = Map.of("x", 1);
    assertThat(SchemaValueNesting.isTooDeep(Map.of("a", shared, "b", shared))).isFalse();
  }

  @Test
  void theRefusalNamesTheValueAndTheLimit() {
    final SchemaException refusal = SchemaValueNesting.refusal("the custom value 'k' of type 'T'");

    assertThat(refusal).hasMessageContaining("the custom value 'k' of type 'T'").hasMessageContaining(String.valueOf(MAX_DEPTH));
  }

  @Test
  void theSchemaReaderAcceptsWhatTheDefaultReaderRefuses() {
    final int depth = 600;
    final String document = "{\"types\":" + "{\"a\":".repeat(depth) + "1" + "}".repeat(depth) + "}";

    assertThatThrownBy(() -> new JSONObject(document)).isInstanceOf(JSONException.class);

    final JSONObject parsed = LocalSchema.parseSchemaJSON(document);
    assertThat(parsed.has("types")).isTrue();
    // the value is read whole, and converted to the maps and lists the schema holds it in
    assertThat(SchemaValueNesting.isTooDeep(parsed.toMap())).isTrue();
    assertThat(parsed.toString()).isEqualTo(document);
  }

  @Test
  void aDocumentAtTheReaderLimitIsReadAndWrittenBack() {
    final int depth = LocalSchema.SCHEMA_JSON_NESTING_LIMIT;
    final String document = "{\"a\":".repeat(depth) + "1" + "}".repeat(depth);

    final JSONObject parsed = LocalSchema.parseSchemaJSON(document);

    // what the load does with a stored value: held as maps, then written again by the next save
    final Map<String, Object> value = parsed.toMap();
    assertThat(new JSONObject(value).toString()).isEqualTo(document);
    assertThat(parsed.copy().toString()).isEqualTo(document);
  }

  @Test
  void aReaderWithItsOwnLimitReadsUpToIt() {
    final String document = "{\"a\":".repeat(5) + "1" + "}".repeat(5);

    assertThat(new JSONObject(document, 5).toString()).isEqualTo(document);
    assertThatThrownBy(() -> new JSONObject(document, 4)).isInstanceOf(JSONException.class)
        .hasMessageContaining("Invalid JSON object format");
    assertThat(new JSONObject((String) null, 5).isEmpty()).isTrue();
  }

  @Test
  void theSchemaReaderStopsAtItsOwnLimit() {
    final int depth = LocalSchema.SCHEMA_JSON_NESTING_LIMIT + 50;
    final String document = "{\"a\":".repeat(depth) + "1" + "}".repeat(depth);

    assertThatThrownBy(() -> LocalSchema.parseSchemaJSON(document)).isInstanceOf(JSONException.class);
  }

  private static Object nested(final int depth, final boolean lists) {
    return nested(depth, lists, "leaf");
  }

  private static Object nested(final int depth, final boolean lists, final Object leaf) {
    Object value = leaf;
    for (int i = 0; i < depth; i++) {
      if (lists) {
        final List<Object> level = new ArrayList<>(1);
        level.add(value);
        value = level;
      } else {
        final Map<String, Object> level = new HashMap<>(2);
        level.put("k", value);
        value = level;
      }
    }
    return value;
  }
}
