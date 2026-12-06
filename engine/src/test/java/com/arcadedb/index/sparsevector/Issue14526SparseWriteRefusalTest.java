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
import com.arcadedb.index.IndexException;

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

  @Test
  void anInvalidUpdateIsRefusedAndKeepsTheStoredWeights() {
    database.transaction(() -> database.command("sql", "INSERT INTO S SET t = [1], w = [1.0]"));
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE S SET w = [-1.0]")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("non-negative finite");
    assertThat(database.query("sql", "SELECT w FROM S").next().<float[]>getProperty("w")).containsExactly(1.0f);
  }
}
