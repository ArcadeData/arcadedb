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
package com.arcadedb.serializer;

import com.arcadedb.TestHelper;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.graph.VirtualVertex;
import com.arcadedb.query.sql.executor.HeapEstimator;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Consumer;
import java.util.function.LongConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The size of the JSON of a row is counted while the serializers build it, and its serialization stops as soon as the heap that pays
 * for it is over.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class JsonEncodingBudgetTest extends TestHelper {
  private static final int LEVELS = 16;

  private static final class LimitedHeap implements LongConsumer {
    private final long limit;
    private       long charged;

    private LimitedHeap(final long limit) {
      this.limit = limit;
    }

    @Override
    public void accept(final long bytes) {
      charged += bytes;
      if (charged > limit)
        throw new HeapLimitExceededException("the heap of the test is over");
    }
  }

  private static Object nestedLists(final Object leaf, final int levels) {
    Object value = leaf;
    for (int i = 0; i < levels; i++)
      value = List.of(value, value);
    return value;
  }

  private static Object nestedMaps(final int levels) {
    Object value = 1;
    for (int i = 0; i < levels; i++)
      value = Map.of("a", value, "b", value);
    return value;
  }

  private static Object nestedArrays(final int levels) {
    Object value = 1;
    for (int i = 0; i < levels; i++)
      value = new Object[] { value, value };
    return value;
  }

  private static Object nestedRows(final int levels) {
    Object value = 1;
    for (int i = 0; i < levels; i++)
      value = new ResultInternal(Map.of("a", value, "b", value));
    return value;
  }

  private static List<Object> nestedValues() {
    return List.of(nestedLists(1, LEVELS), nestedMaps(LEVELS), nestedArrays(LEVELS), nestedRows(LEVELS));
  }

  private static void assertStops(final Consumer<JsonEncodingBudget> serialization) {
    final LimitedHeap heap = new LimitedHeap(1024 * 1024);
    assertThatThrownBy(() -> serialization.accept(new JsonEncodingBudget(heap, null))).isInstanceOf(HeapLimitExceededException.class);
    assertThat(heap.charged).as("refused with the first charge that does not fit").isLessThan(1024 * 1024 + 64 * 1024);
  }

  @Test
  void aRowStopsWhenItsNestedValuesDoNotFitTheHeap() {
    final JsonSerializer serializer = JsonSerializer.createJsonSerializer().setUseCollectionSizeForEdges(false);
    for (final Object value : nestedValues()) {
      assertStops(budget -> serializer.serializeResult(database, new ResultInternal(Map.of("v", value)), budget));
      assertStops(budget -> serializer.serializeValue(database, value, budget));
      assertStops(budget -> serializer.serializeDocument(new VirtualVertex(database, List.of("V"), Map.of("v", value)), budget));
      assertStops(budget -> JsonSerializer.countValue(value, true, budget));
    }
  }

  @Test
  void aGraphElementStopsWhenItsNestedValuesDoNotFitTheHeap() {
    final JsonGraphSerializer serializer = JsonGraphSerializer.createJsonGraphSerializer();
    for (final Object value : nestedValues())
      assertStops(budget -> serializer.serializeGraphElement(new VirtualVertex(database, List.of("V"), Map.of("v", value)), budget));

    Object nested = 1;
    for (int i = 0; i < LEVELS; i++)
      nested = List.of(new VirtualVertex(database, List.of("V"), Map.of("a", nested, "b", Map.of("c", nested))));
    final Object vertices = nested;
    assertStops(budget -> serializer.serializeGraphElement(new VirtualVertex(database, List.of("V"), Map.of("v", vertices)), budget));
  }

  @Test
  void withNoHeapToChargeOneValueHasAFixedLimit() {
    final String text = "x".repeat(1024 * 1024);
    final JsonSerializer serializer = JsonSerializer.createJsonSerializer();

    final List<String> small = Collections.nCopies(60, text);
    final Map<String, Object> columns = new LinkedHashMap<>();
    for (int i = 0; i < 4; i++)
      columns.put("c" + i, small);
    // each column is a value of its own
    assertThat(serializer.serializeResult(database, new ResultInternal(columns), new JsonEncodingBudget(null, null)).length()).isEqualTo(4);

    final Object large = nestedLists(text, 10);
    assertThatThrownBy(
        () -> serializer.serializeResult(database, new ResultInternal(Map.of("v", large)), new JsonEncodingBudget(null, null)))
        .isInstanceOf(HeapLimitExceededException.class).hasMessageContaining(String.valueOf(JsonEncodingBudget.MAX_TEXT_LENGTH));
    assertThatThrownBy(() -> serializer.serializeValue(database, large, new JsonEncodingBudget(null, null)))
        .isInstanceOf(HeapLimitExceededException.class);
  }

  @Test
  void aRecordWithNoPropertiesIsChargedToo() {
    database.getSchema().createVertexType("Empty");
    database.transaction(() -> {
      final MutableDocument vertex = database.newVertex("Empty");
      vertex.save();

      final JsonSerializer serializer = JsonSerializer.createJsonSerializer();
      final LimitedHeap rowHeap = new LimitedHeap(Long.MAX_VALUE);
      final JSONObject row = serializer.serializeResult(database, new ResultInternal(vertex), new JsonEncodingBudget(rowHeap, null));
      assertThat(rowHeap.charged).isGreaterThanOrEqualTo(HeapEstimator.estimateJson(row));

      final LimitedHeap documentHeap = new LimitedHeap(Long.MAX_VALUE);
      final JSONObject document = serializer.serializeDocument(vertex, new JsonEncodingBudget(documentHeap, null));
      assertThat(documentHeap.charged).isGreaterThanOrEqualTo(HeapEstimator.estimateJson(document));
    });
  }

  @Test
  void aBudgetServesTheNextRowAfterOneItRefused() {
    final JsonSerializer serializer = JsonSerializer.createJsonSerializer();
    final JsonEncodingBudget budget = new JsonEncodingBudget(null, null);
    final Object large = nestedLists("x".repeat(1024 * 1024), 10);

    assertThatThrownBy(() -> serializer.serializeResult(database, new ResultInternal(Map.of("v", large)), budget))
        .isInstanceOf(HeapLimitExceededException.class);
    assertThat(serializer.serializeResult(database, new ResultInternal(Map.of("v", 1)), budget).getInt("v")).isEqualTo(1);
  }

  @Test
  void theCheckOfTheCallerStopsALongSerialization() {
    final JsonSerializer serializer = JsonSerializer.createJsonSerializer();
    final int[] checks = { 0 };
    final JsonEncodingBudget budget = new JsonEncodingBudget(bytes -> {
    }, () -> {
      if (++checks[0] == 5)
        throw new TimeoutException("stopped");
    });

    assertThatThrownBy(() -> serializer.serializeResult(database, new ResultInternal(Map.of("v", nestedLists(1, LEVELS))), budget))
        .isInstanceOf(TimeoutException.class);
    assertThat(checks[0]).isEqualTo(5);
  }

  @Test
  void theCheckRunsOverManySmallRowsToo() {
    final JsonSerializer serializer = JsonSerializer.createJsonSerializer();
    final int[] checks = { 0 };
    final JsonEncodingBudget budget = new JsonEncodingBudget(null, () -> checks[0]++);
    for (int i = 0; i < 2_000; i++)
      serializer.serializeResult(database, new ResultInternal(Map.of("v", i)), budget);

    assertThat(checks[0]).isPositive();
  }

  @Test
  void theOutputIsTheSameWithABudgetAndItsChargeFollowsTheHeapEstimate() {
    database.getSchema().createVertexType("Node");
    database.transaction(() -> {
      final MutableDocument node = database.newVertex("Node").set("name", "first");
      node.save();

      final Map<String, Object> columns = new LinkedHashMap<>();
      columns.put("none", null);
      columns.put("text", "x".repeat(500));
      columns.put("number", 42L);
      columns.put("nan", Double.NaN);
      columns.put("decimal", new BigDecimal("123456789012345678901234567890.123"));
      columns.put("flag", true);
      columns.put("date", LocalDate.of(2026, 1, 2));
      columns.put("dateTime", LocalDateTime.of(2026, 1, 2, 3, 4, 5, 6_000_000));
      columns.put("vector", new float[] { 1F, 2.5F, Float.NaN });
      columns.put("array", new Object[] { 1, "two", List.of(3) });
      columns.put("record", node);
      columns.put("link", node.getIdentity());
      columns.put("json", new JSONObject().put("a", new JSONObject().put("b", 1)));
      columns.put("other", new StringBuilder("written as its text"));
      columns.put("list", new ArrayList<>(List.of(1, "two", LocalDate.of(2026, 1, 2), Map.of("k", List.of(1.5D)))));
      columns.put("iterator", List.of(1, 2));

      final ResultInternal row = new ResultInternal(columns);
      final JsonSerializer serializer = JsonSerializer.createJsonSerializer().setUseCollectionSizeForEdges(false);
      final LimitedHeap heap = new LimitedHeap(Long.MAX_VALUE);
      final JSONObject counted = serializer.serializeResult(database, row, new JsonEncodingBudget(heap, null));
      assertThat(counted.toString()).isEqualTo(serializer.serializeResult(database, row).toString());
      final long estimate = HeapEstimator.estimateJson(counted);
      assertThat(heap.charged).isBetween(estimate, estimate * 3);

      final JsonGraphSerializer graphSerializer = JsonGraphSerializer.createJsonGraphSerializer();
      final VirtualVertex vertex = new VirtualVertex(database, List.of("V"), columns);
      final LimitedHeap graphHeap = new LimitedHeap(Long.MAX_VALUE);
      final JSONObject element = graphSerializer.serializeGraphElement(vertex, new JsonEncodingBudget(graphHeap, null));
      assertThat(element.toString()).isEqualTo(graphSerializer.serializeGraphElement(vertex).toString());
      final long elementEstimate = HeapEstimator.estimateJson(element);
      assertThat(graphHeap.charged).isBetween(elementEstimate, elementEstimate * 3);

      final JSONObject document = serializer.serializeDocument(node, new JsonEncodingBudget(heap, null));
      assertThat(document.toString()).isEqualTo(serializer.serializeDocument(node).toString());
    });
  }

  @Test
  void theWrittenLengthOfATextIsTheOneOfItsJson() {
    for (int c = 0; c < 0x3000; c++)
      assertWrittenLength(String.valueOf((char) c));

    final Random random = new Random(7);
    final String characters = "abc (){}\"\\\n\t\u0001\u001f\u007f\u00e8\u0122\u2028\u2029\u4e22";
    for (int round = 0; round < 2_000; round++) {
      final int length = random.nextInt(round % 10 == 0 ? 5_000 : 200);
      // from texts of plain characters only to texts that mix every kind
      final int kinds = 1 + random.nextInt(characters.length());
      final StringBuilder text = new StringBuilder(length);
      for (int i = 0; i < length; i++)
        text.append(characters.charAt(random.nextInt(8) == 0 ? random.nextInt(kinds) : random.nextInt(3)));
      assertWrittenLength(text.toString());
    }
  }

  private static void assertWrittenLength(final String text) {
    // the text between {"v":" and "}
    assertThat(JsonEncodingBudget.writtenLength(text)).as("%s", text).isEqualTo(new JSONObject().put("v", text).toString().length() - 8);
  }

  @Test
  void anEscapedCharacterIsCountedAtItsWrittenSize() {
    final JsonSerializer serializer = JsonSerializer.createJsonSerializer();
    final int length = 1024 * 1024;
    for (final Object value : new Object[] { "\u0001".repeat(length), Map.of("\u0001".repeat(length), 1),
        Collections.nCopies(length / 16, "\u0001".repeat(16)) }) {
      final LimitedHeap heap = new LimitedHeap(Long.MAX_VALUE);
      final JSONObject row = serializer.serializeResult(database, new ResultInternal(Map.of("v", value)), new JsonEncodingBudget(heap, null));
      assertThat(heap.charged).isGreaterThanOrEqualTo(row.toString().length() - 5L * JsonEncodingBudget.UNSCANNED_CHARACTERS);
    }

    // twenty million characters, more than a hundred million once written
    assertThatThrownBy(() -> serializer.serializeValue(database, "\u0001".repeat(20_000_000), new JsonEncodingBudget(null, null)))
        .isInstanceOf(HeapLimitExceededException.class);
  }

}
