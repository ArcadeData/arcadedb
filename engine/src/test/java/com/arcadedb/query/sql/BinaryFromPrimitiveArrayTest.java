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
package com.arcadedb.query.sql;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Document;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A list of numbers nested in a map parameter over HTTP is parsed to a primitive array ({@code long[]}). A BINARY property took
 * the list from {@code SET b = :v}, but refused the same list inside {@code INSERT ... CONTENT :c} and {@code UPDATE ... MERGE :m}
 * with "Cannot convert type 'class [J' to 'BINARY'": only a collection was converted to {@code byte[]}.
 */
class BinaryFromPrimitiveArrayTest extends TestHelper {

  @BeforeEach
  void createType() {
    final DocumentType type = database.getSchema().createDocumentType("T14769");
    type.createProperty("k", Type.INTEGER);
    type.createProperty("b", Type.BINARY);
  }

  // Regression: #14769
  @Test
  void contentMapParameterWithLongArrayIsStoredAsBinary() {
    database.transaction(() -> database.command("sql", "INSERT INTO T14769 CONTENT :c",
        Map.of("c", Map.of("k", 1, "b", new long[] { 97, 98, 99 }))));

    assertThat(binaryOf(1)).containsExactly(97, 98, 99);
  }

  // Regression: #14769
  @Test
  void mergeMapParameterWithPrimitiveArraysIsStoredAsBinary() {
    database.transaction(() -> database.command("sql", "INSERT INTO T14769 SET k = 1, b = [1]"));

    database.transaction(() -> database.command("sql", "UPDATE T14769 MERGE :m WHERE k = 1", Map.of("m", Map.of("b", new long[] { 100 }))));
    assertThat(binaryOf(1)).containsExactly(100);

    database.transaction(() -> database.command("sql", "UPDATE T14769 MERGE :m WHERE k = 1", Map.of("m", Map.of("b", new int[] { -128, 127 }))));
    assertThat(binaryOf(1)).containsExactly(-128, 127);

    database.transaction(() -> database.command("sql", "UPDATE T14769 MERGE :m WHERE k = 1", Map.of("m", Map.of("b", new short[] { 5 }))));
    assertThat(binaryOf(1)).containsExactly(5);
  }

  // Regression: #14769
  @Test
  void contentMapParameterWithFloatingPointArrayIsStoredAsBinary() {
    // a JSON list holding a decimal number arrives as double[]: its items are truncated as from a List<Double>
    database.transaction(() -> database.command("sql", "INSERT INTO T14769 CONTENT :c",
        Map.of("c", Map.of("k", 1, "b", new double[] { 1.0, 2.5, -128.0 }))));
    assertThat(binaryOf(1)).containsExactly(1, 2, -128);

    database.transaction(() -> database.command("sql", "UPDATE T14769 MERGE :m WHERE k = 1",
        Map.of("m", Map.of("b", new float[] { 127f, 0f }))));
    assertThat(binaryOf(1)).containsExactly(127, 0);
  }

  // Regression: #14769
  @Test
  void floatingPointValueOutsideTheByteRangeOrNaNIsRefused() {
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO T14769 CONTENT :c",
        Map.of("c", Map.of("k", 2, "b", new double[] { 97.0, 128.0 }))))).hasStackTraceContaining("BYTE");

    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO T14769 CONTENT :c",
        Map.of("c", Map.of("k", 3, "b", new float[] { Float.NaN }))))).hasStackTraceContaining("NaN");

    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO T14769 CONTENT :c",
        Map.of("c", Map.of("k", 4, "b", new int[] { -129 }))))).hasStackTraceContaining("BYTE");

    assertThat(database.countType("T14769", false)).isZero();
  }

  // Regression: #14769
  @Test
  void valueOutsideTheByteRangeIsRefusedAsFromAList() {
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO T14769 CONTENT :c",
        Map.of("c", Map.of("k", 2, "b", new long[] { 97, 300 }))))).hasStackTraceContaining("BYTE");

    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO T14769 SET k = 3, b = :v",
        Map.of("v", List.of(97, 300))))).hasStackTraceContaining("BYTE");

    assertThat(database.countType("T14769", false)).isZero();
  }

  private byte[] binaryOf(final int k) {
    final Document doc = database.query("sql", "SELECT FROM T14769 WHERE k = ?", k).next().getRecord().get().asDocument();
    assertThat(doc.get("b")).isInstanceOf(byte[].class);
    return doc.getBinary("b");
  }
}
