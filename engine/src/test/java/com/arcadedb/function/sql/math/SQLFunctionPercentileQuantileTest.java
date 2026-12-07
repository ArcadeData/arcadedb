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
package com.arcadedb.function.sql.math;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * percentile() documents its quantiles as numbers from 0 to 1. A quantile that is not such a number is the caller's mistake: it
 * used to fail with an IndexOutOfBoundsException (NaN, a server fault), with the message of the number parser (a text), or to
 * be answered as the nearest end of the sorted values (a number outside 0..1).
 */
class SQLFunctionPercentileQuantileTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.getSchema().createDocumentType("Score");
    database.transaction(() -> {
      for (int i = 1; i <= 5; i++)
        database.newDocument("Score").set("v", i).save();
    });
  }

  @Test
  void aQuantileThatIsNoNumberFromZeroToOneIsRefusedAsTheCallersMistake() {
    for (final String quantile : new String[] { "(0.0 / 0)", "'NaN'", "'abc'", "''", "1.5", "-0.1", "2", "[0.5]", "'Infinity'" })
      assertThatThrownBy(() -> drain("SELECT percentile(v, " + quantile + ") AS p FROM Score")).as(quantile)
          .isInstanceOf(InvalidArgumentException.class).hasMessageContaining("quantiles must be numbers from 0 to 1")
          .satisfies(e -> assertThat(ErrorCategory.of(e)).isEqualTo(ErrorCategory.VALIDATION));

    // the bad quantile can follow a good one
    assertThatThrownBy(() -> drain("SELECT percentile(v, 0.5, (0.0 / 0)) AS p FROM Score")).isInstanceOf(InvalidArgumentException.class);
  }

  @Test
  void theEndsOfTheRangeAndANumberWrittenAsTextAreAccepted() {
    assertThat(single("SELECT percentile(v, 0) AS p FROM Score")).isEqualTo(1);
    assertThat(single("SELECT percentile(v, 1) AS p FROM Score")).isEqualTo(5);
    assertThat(single("SELECT percentile(v, 0.5) AS p FROM Score")).isEqualTo(3.0);
    assertThat(single("SELECT percentile(v, '0.5') AS p FROM Score")).isEqualTo(3.0);
  }

  /**
   * ts.percentile() documents the same 0..1 range, but its range check let NaN through: the position of the percentile was NaN,
   * which the cast to int turned into 0, so it silently answered the smallest value.
   */
  @Test
  void tsPercentileRefusesANaNQuantile() {
    assertThatThrownBy(() -> drain("SELECT ts.percentile(v, (0.0 / 0)) AS p FROM Score")).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Percentile must be between 0.0 and 1.0")
        .satisfies(e -> assertThat(ErrorCategory.of(e)).isEqualTo(ErrorCategory.VALIDATION));

    assertThat(single("SELECT ts.percentile(v, 0.5) AS p FROM Score")).isEqualTo(3.0);
  }

  private void drain(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        rs.next();
    }
  }

  private Object single(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next().getProperty("p");
    }
  }
}
