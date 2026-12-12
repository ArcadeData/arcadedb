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
package com.arcadedb.index.sparsevector;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.TypeIndex;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14526
 * <p>
 * A sparse vector write with invalid data is refused as the caller's mistake, with an {@link IllegalArgumentException} as the
 * dense index refuses a vector of the wrong size, not with an {@link IndexException} that the server answers as an internal
 * error (HTTP 500). Nothing is stored.
 */
class Issue14526SparseWriteRefusalTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE S");
      database.command("sql", "CREATE PROPERTY S.t ARRAY_OF_INTEGERS");
      database.command("sql", "CREATE PROPERTY S.w ARRAY_OF_FLOATS");
      database.command("sql", "CREATE INDEX ON S (t, w) LSM_SPARSE_VECTOR METADATA {dimensions: 8}");
    });
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "[9]    | [1.0]  | out of range",
      "[-1]   | [1.0]  | must be >= 0",
      "[1, 2] | [1.0]  | same length",
      "[2]    | [-3.0] | non-negative finite",
      "[2]    | [0.0 / 0.0] | non-negative finite" })
  void anInvalidInsertIsRefusedAsTheCallersMistake(final String t, final String w, final String message) {
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO S SET t = " + t + ", w = " + w)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(message);
    assertThat(database.countType("S", false)).isZero();
  }

  /**
   * A row stored before its properties were declared keeps what it was given, and the index built over it meets that value
   * in the conversions of {@code put}: a dimension that is not a whole number (#10789), an element that is not a number. Each
   * is the caller's data too, and {@code put} refuses it as such, under the wrapper the index builder puts on every failure.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "[0, 2.5] | [1.0, 1.0] | whole number",
      "[0, 'a'] | [1.0, 1.0] | indices must be numbers",
      "[0, 1]   | [1.0, 'b'] | weights must be numbers" })
  void anIndexBuiltOverAnInvalidStoredRowIsRefusedAsTheCallersMistake(final String t, final String w, final String message) {
    database.command("sql", "CREATE DOCUMENT TYPE R");
    database.transaction(() -> database.command("sql", "INSERT INTO R SET t = " + t + ", w = " + w));
    database.command("sql", "CREATE PROPERTY R.t ARRAY_OF_INTEGERS");
    database.command("sql", "CREATE PROPERTY R.w ARRAY_OF_FLOATS");
    assertThatThrownBy(() -> database.command("sql", "CREATE INDEX ON R (t, w) LSM_SPARSE_VECTOR"))
        .hasRootCauseInstanceOf(IllegalArgumentException.class)
        .rootCause()
        .hasMessageContaining(message);
  }

  @Test
  void aNullBoxedWeightIsRefusedAsTheCallersMistakeNotANullPointer() {
    final LSMSparseVectorIndex index = (LSMSparseVectorIndex) ((TypeIndex) database.getSchema().getIndexByName("S[t,w]"))
        .getIndexesOnBuckets()[0];
    final RID rid = new RID(index.getAssociatedBucketId(), 0L);
    database.transaction(() -> assertThatThrownBy(
        () -> index.put(new Object[] { new int[] { 1 }, new Float[] { null } }, new RID[] { rid }))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("weights must be numbers"));
  }

  @Test
  void anInvalidUpdateIsRefusedAndKeepsTheStoredWeights() {
    database.transaction(() -> database.command("sql", "INSERT INTO S SET t = [1], w = [1.0]"));
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE S SET w = [-1.0]")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("non-negative finite");
    assertThat(database.query("sql", "SELECT w FROM S").next().<float[]>getProperty("w")).containsExactly(1.0f);
  }
}
