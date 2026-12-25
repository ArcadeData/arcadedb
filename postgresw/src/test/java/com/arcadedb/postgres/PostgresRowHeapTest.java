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
package com.arcadedb.postgres;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Binary;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.query.sql.executor.HeapEstimator;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.serializer.JsonEncodingBudget;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The size of a row is taken while its values are encoded: one that does not fit is refused with an error, and what was charged for
 * it goes back to the budget. Ordinary values are encoded as they always were.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class PostgresRowHeapTest {
  private final PostgresSessionHeap session = new PostgresSessionHeap();

  @AfterEach
  void reset() {
    session.close();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
  }

  /** With a budget and without one. */
  @ParameterizedTest
  @ValueSource(longs = { 32, 0 })
  void aLargeNestedValueIsRefusedInEveryFormat(final long budgetMB) {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(budgetMB);
    final long baseline = QueryHeapBudget.getReservedBytes();

    final Object list = nested(30);
    final Map<String, Object> map = Map.of("a", list);
    final List<Object> texts = Collections.nCopies(3_000, "x".repeat(100_000));

    for (final Object value : List.of(list, List.of(map), map, texts, new Object[] { list }))
      for (final PostgresType type : List.of(PostgresType.JSON, PostgresType.JSONB, PostgresType.ARRAY_TEXT, PostgresType.ARRAY_JSON,
          PostgresType.ARRAY_JSONB)) {
        assertRefused(heap -> type.toText(type, value, heap));
        // a map is no array, and is refused as such in the binary format of one
        if (!(value instanceof Map && type.isArrayType()))
          assertRefused(heap -> type.serializeAsBinary(type, new Binary(), value, heap));
      }

    assertThat(session.getUsedBytes()).isZero();
    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(baseline);
  }

  @ParameterizedTest
  @ValueSource(longs = { 32, 0 })
  void theTextOfADecimalIsCountedBeforeItIsWritten(final long budgetMB) {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(budgetMB);
    final BigDecimal large = new BigDecimal("1E+1000000000");
    assertRefused(heap -> PostgresType.NUMERIC.toText(PostgresType.NUMERIC, large, heap));
    assertRefused(heap -> PostgresType.NUMERIC.toText(PostgresType.NUMERIC, new BigDecimal("1E-1000000000"), heap));
    assertRefused(heap -> PostgresType.ARRAY_NUMERIC.toText(PostgresType.ARRAY_NUMERIC, List.of(large), heap));
    // the zeros of the elements add up
    assertRefused(heap -> PostgresType.ARRAY_NUMERIC.toText(PostgresType.ARRAY_NUMERIC,
        Collections.nCopies(100_000, new BigDecimal("1E+1024")), heap));
    // the digits count too: 2,000 of them after 99,998,001 zeros
    final BigDecimal digits = new BigDecimal(new BigInteger("7".repeat(2_000)), 100_000_001);
    assertRefused(heap -> PostgresType.NUMERIC.toText(PostgresType.NUMERIC, digits, heap));
    assertRefused(heap -> PostgresType.ARRAY_NUMERIC.toText(PostgresType.ARRAY_NUMERIC, List.of(digits), heap));

    try (final PostgresRowHeap heap = new PostgresRowHeap(session)) {
      final BigDecimal ordinary = new BigDecimal("1E+2000");
      assertThat(PostgresType.NUMERIC.toText(PostgresType.NUMERIC, ordinary, heap)).isEqualTo(ordinary.toPlainString());
    }
  }

  @Test
  void aZeroIsCountedAsItIsWritten() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(0);
    final int elements = 50_000;
    try (final PostgresRowHeap heap = new PostgresRowHeap(session)) {
      assertThat(PostgresType.ARRAY_NUMERIC.toText(PostgresType.ARRAY_NUMERIC,
          Collections.nCopies(elements, new BigDecimal("0E+2000")), heap)).hasSize(2 * elements + 1);
      // the digits of a decimal are counted once, whatever its scale: 60 million characters fit the limit of 100
      final BigDecimal digits = new BigDecimal("7".repeat(75) + "." + "7".repeat(1025));
      assertThat(PostgresType.ARRAY_NUMERIC.toText(PostgresType.ARRAY_NUMERIC, Collections.nCopies(elements, digits), heap))
          .hasSize(elements * (1101 + 1) + 1);
      final int many = 4_000_001;
      assertThat(PostgresType.ARRAY_NUMERIC.toText(PostgresType.ARRAY_NUMERIC, Collections.nCopies(many, new BigDecimal("1E+9")), heap))
          .hasSize(many * 11 + 1);
    }
  }

  @ParameterizedTest
  @ValueSource(longs = { 32, 0 })
  void theNamesOfAJsonDocumentAreCounted(final long budgetMB) {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(budgetMB);
    final JSONObject small = new JSONObject().put("a", 1).put("b", new JSONArray().put("x").put(true));
    final JSONObject json = new JSONObject().put("n".repeat((int) JsonEncodingBudget.MAX_TEXT_LENGTH), 0);
    for (final Object value : List.of(json, List.of(json), List.of(new JSONArray().put(json))))
      assertRefused(heap -> PostgresType.JSON.toText(PostgresType.JSON, value, heap));
    try (final PostgresRowHeap heap = new PostgresRowHeap(session)) {
      assertThat(PostgresType.JSON.toText(PostgresType.JSON, small, heap)).isEqualTo(small.toString());
    }
  }

  @Test
  void theDigitsOfADecimalAreCountedWhateverItsScale() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1);
    // built from its bits: a million digits are not worth parsing
    final BigDecimal integer = new BigDecimal(BigInteger.ONE.shiftLeft(5_000_000));
    assertRefused(heap -> PostgresType.NUMERIC.toText(PostgresType.NUMERIC, integer, heap));
  }

  @Test
  void theColumnsOfARowAddUp() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(8);
    final String text = "x".repeat(1024 * 1024);
    try (final PostgresRowHeap heap = new PostgresRowHeap(session)) {
      final Binary row = new Binary();
      // One such column fits the budget
      PostgresType.TEXT.serializeAsText(PostgresType.TEXT, row, text, heap);
      heap.endRow();
      assertThat(session.getUsedBytes()).isZero();

      assertThatThrownBy(() -> {
        for (int i = 0; i < 20; i++)
          PostgresType.TEXT.serializeAsText(PostgresType.TEXT, row, text, heap);
      }).isInstanceOf(HeapLimitExceededException.class);
    }
    assertThat(session.getUsedBytes()).isZero();
  }

  @Test
  void theFixedLimitOfARowAppliesWithoutABudget() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(0);
    try (final PostgresRowHeap heap = new PostgresRowHeap(session)) {
      heap.written(PostgresRowHeap.MAX_ROW_LENGTH);
      assertThatThrownBy(() -> heap.written(1)).isInstanceOf(HeapLimitExceededException.class).hasMessageContaining("row");
      heap.endRow();
      heap.written(1);
    }
  }

  @Test
  void ordinaryValuesAreEncodedAsBefore() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(32);
    final List<Object> list = new ArrayList<>(List.of(1, 2.5D, "a\"b", true, List.of(1, "x"), Map.of("k", 7)));
    list.add(null);
    try (final PostgresRowHeap heap = new PostgresRowHeap(session)) {
      assertThat(PostgresType.JSON.toText(PostgresType.JSON, list, heap)).isEqualTo("[1,2.5,\"a\\\"b\",true,[1,\"x\"],{\"k\":7},null]");
      assertThat(PostgresType.ARRAY_TEXT.toText(PostgresType.ARRAY_TEXT, list, heap))
          .isEqualTo("{1,2.5,\"a\\\"b\",true,\"[1,\\\"x\\\"]\",\"{\\\"k\\\":7}\",NULL}");
      assertThat(PostgresType.ARRAY_NUMERIC.toText(PostgresType.ARRAY_NUMERIC, List.of(new BigDecimal("1E+3")), heap)).isEqualTo("{1000}");
      assertThat(PostgresType.ARRAY_BYTEA.toText(PostgresType.ARRAY_BYTEA, List.of(new byte[] { 1, (byte) 0xAB }), heap))
          .isEqualTo("{\"\\\\x01ab\"}");

      final Binary binary = new Binary();
      PostgresType.ARRAY_INT.serializeAsBinary(PostgresType.ARRAY_INT, binary, List.of(5, 6), heap);
      assertThat(binary.position()).isEqualTo(4 + 20 + 2 * 8);
      binary.flip();
      assertThat(binary.getInt()).isEqualTo(20 + 2 * 8);
    }
    assertThat(session.getUsedBytes()).as("a small row never reaches the tracker").isZero();
  }

  @Test
  void aLazyMultiValueIsNotReadPastTheBudget() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(2);
    final int[] read = new int[1];
    final Iterator<Object> endless = new Iterator<>() {
      @Override
      public boolean hasNext() {
        return true;
      }

      @Override
      public Object next() {
        ++read[0];
        return "x".repeat(1000);
      }
    };
    try (final PostgresSessionHeap.Charge charge = session.newCharge("test")) {
      assertThatThrownBy(() -> PostgresType.materializeLazyMultiValue(endless, element -> charge.add(HeapEstimator.estimate(element))))
          .isInstanceOf(HeapLimitExceededException.class);
    }
    assertThat(read[0]).isLessThan(10_000);
    assertThat(session.getUsedBytes()).isZero();
  }

  @Test
  void aSharedChargeGoesBackWithItsLastHolder() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(32);
    final PostgresSessionHeap.Charge charge = session.newCharge("test");
    charge.add(1000);
    assertThat(session.getUsedBytes()).isZero();
    charge.flush();
    assertThat(session.getUsedBytes()).isEqualTo(1000);

    final PostgresSessionHeap.Charge shared = charge.retain();
    charge.release();
    assertThat(session.getUsedBytes()).isEqualTo(1000);
    shared.release();
    assertThat(session.getUsedBytes()).isZero();
  }

  @Test
  void aRefusedChargeKeepsWhatWasChargedBefore() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(2);
    final PostgresSessionHeap.Charge charge = session.newCharge("test");
    charge.add(PostgresSessionHeap.FORWARD_BYTES);
    assertThatThrownBy(() -> charge.add(64L * 1024 * 1024)).isInstanceOf(HeapLimitExceededException.class);
    assertThat(session.getUsedBytes()).isEqualTo(PostgresSessionHeap.FORWARD_BYTES);
    charge.release();
    assertThat(session.getUsedBytes()).isZero();
  }

  @Test
  void aControlStatementIsLetThroughUpToALimit() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1);
    final PostgresSessionHeap.Charge held = session.newCharge("test");
    assertThatThrownBy(() -> {
      while (true)
        held.add(PostgresSessionHeap.FORWARD_BYTES);
    }).isInstanceOf(HeapLimitExceededException.class);

    final List<PostgresSessionHeap.Charge> charges = new ArrayList<>();
    for (int round = 0; round < 3; round++) {
      final int before = charges.size();
      assertThatThrownBy(() -> {
        while (true) {
          final PostgresSessionHeap.Charge charge = session.newCharge("test");
          charge.addControl(PostgresSessionHeap.CONTROL_BYTES / 4);
          charges.add(charge);
        }
      }).isInstanceOf(HeapLimitExceededException.class);
      // the last ones went past the budget, and give their place back
      assertThat(charges.size() - before).isGreaterThanOrEqualTo(4);
      charges.forEach(PostgresSessionHeap.Charge::release);
      charges.clear();
    }
    held.release();
    assertThat(session.getUsedBytes()).isZero();
  }

  @Test
  void aStatementIsSizedByItsTokens() {
    assertThat(PostgresNetworkExecutor.countTokens("")).isZero();
    assertThat(PostgresNetworkExecutor.countTokens("SELECT a_1, 'some text, here' FROM `my type`")).isEqualTo(6);
    assertThat(PostgresNetworkExecutor.countTokens("x = 'open")).isEqualTo(3);
    assertThat(PostgresNetworkExecutor.countTokens("1,".repeat(3))).isEqualTo(6);
  }

  private interface Encoding {
    void run(PostgresRowHeap heap);
  }

  private void assertRefused(final Encoding encoding) {
    try (final PostgresRowHeap heap = new PostgresRowHeap(session)) {
      assertThatThrownBy(() -> encoding.run(heap)).isInstanceOf(HeapLimitExceededException.class);
    }
  }

  /** Lists within lists, {@code depth} levels of them. */
  private static Object nested(final int depth) {
    Object value = List.of(1);
    for (int i = 0; i < depth; i++)
      value = List.of(value, value);
    return value;
  }
}
