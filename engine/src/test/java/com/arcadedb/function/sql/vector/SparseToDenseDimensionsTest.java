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
package com.arcadedb.function.sql.vector;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code vector.sparseToDense} expands up to {@link SparseVector#MAX_DENSE_DIMENSIONS} dimensions.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SparseToDenseDimensionsTest extends TestHelper {
  private static final int MAX = 10_000_000;

  @Test
  void theLargestAllowedDimensionsAreExpanded() {
    try (final ResultSet resultSet = database.query("sql",
        "SELECT vector.sparseToDense(vector.sparseCreate([0], [1.0], " + MAX + ")) AS dense")) {
      assertThat(resultSet.next().<float[]>getProperty("dense")).hasSize(MAX);
    }
  }

  @Test
  void declaredDimensionsPastTheLimitAreRefused() {
    assertRefused("SELECT vector.sparseToDense(vector.sparseCreate([0], [1.0], " + (MAX + 1) + ")) AS dense");
  }

  @Test
  void dimensionsInferredPastTheLimitAreRefused() {
    assertRefused("SELECT vector.sparseToDense(vector.sparseCreate([" + MAX + "], [1.0])) AS dense");
  }

  @Test
  void theSparseFormKeepsAnyDimensions() {
    try (final ResultSet resultSet = database.query("sql",
        "SELECT vector.sparseDot(vector.sparseCreate([2000000000], [2.0]), vector.sparseCreate([2000000000], [3.0])) AS dot")) {
      assertThat(resultSet.next().<Float>getProperty("dot")).isEqualTo(6.0f);
    }
  }

  private void assertRefused(final String query) {
    assertThatThrownBy(() -> {
      try (final ResultSet resultSet = database.query("sql", query)) {
        resultSet.next();
      }
    }).isInstanceOf(CommandSQLParsingException.class).hasMessageContaining(String.valueOf(MAX));
  }
}
