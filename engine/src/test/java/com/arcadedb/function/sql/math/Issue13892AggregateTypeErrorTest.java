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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.function.sql.math;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13892: sum(), stDev() and stDevP() over a stored column that holds a non-numeric value are refused as a
 * {@link TypeMismatchException} (Bolt: TypeError, as in Neo4j), not as an {@code IllegalArgumentException} (Bolt: ArgumentError).
 */
class Issue13892AggregateTypeErrorTest extends TestHelper {

  @Test
  void aStoredStringAmongNumbersIsATypeMismatch() {
    load("'a'");
    for (final String aggregate : new String[] { "sum(n.v)", "sum(DISTINCT n.v)", "stDev(n.v)", "stDevP(n.v)" })
      assertThatThrownBy(() -> value(aggregate)).as(aggregate).isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("requires numeric input");
  }

  @Test
  void aStoredBooleanAndADateAreATypeMismatchToo() {
    load("true");
    assertThatThrownBy(() -> value("sum(n.v)")).isInstanceOf(TypeMismatchException.class);
    load("date('2020-01-01')");
    assertThatThrownBy(() -> value("stDev(n.v)")).isInstanceOf(TypeMismatchException.class);
  }

  @Test
  void numbersAndNullsStillAggregate() {
    load("null");
    assertThat(((Number) value("sum(n.v)")).doubleValue()).isEqualTo(1.0);
    assertThat(((Number) value("stDevP(n.v)")).doubleValue()).isEqualTo(0.0);
  }

  private void load(final String second) {
    database.transaction(() -> {
      database.command("opencypher", "MATCH (n:Agg) DETACH DELETE n").close();
      database.command("opencypher", "CREATE (:Agg {v: 1}), (:Agg {v: " + second + "})").close();
    });
  }

  private Object value(final String aggregate) {
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Agg) RETURN " + aggregate + " AS r")) {
      return rs.next().getProperty("r");
    }
  }
}
