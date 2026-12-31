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
package com.arcadedb.function.coll;

import com.arcadedb.TestHelper;
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.function.FunctionRegistry;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * apoc.coll.sum of an empty list is null, as APOC answers it and as apoc.coll.avg / apoc.coll.max / apoc.coll.min
 * already answer it; the ArcadeDB coll.sum keeps its 0.0.
 */
class CollSumEmptyTest extends TestHelper {

  private final CollSum fn = new ApocCollSum();

  // Regression: #13797
  @Test
  void emptyListAnswersNull() {
    assertThat(fn.execute(new Object[] { new ArrayList<>() }, null)).isNull();
  }

  // Regression: #13797
  @Test
  void listOfNumbersAnswersTheirSum() {
    assertThat(fn.execute(new Object[] { new ArrayList<>(List.of(1, 2)) }, null)).isEqualTo(3.0);
  }

  // Regression: #13797
  @Test
  void listOfDoublesAnswersTheirSum() {
    assertThat(fn.execute(new Object[] { new ArrayList<>(List.of(1.5, 2.5)) }, null)).isEqualTo(4.0);
  }

  // Regression: #13797
  @Test
  void nullListAnswersNull() {
    assertThat(fn.execute(new Object[] { null }, null)).isNull();
  }

  // Regression: #13797
  @Test
  void theOwnNamespaceKeepsItsZero() {
    assertThat(new CollSum().execute(new Object[] { new ArrayList<>() }, null)).isEqualTo(0.0);
  }

  // Regression: #13797
  @Test
  void theApocNameIsItsOwnFunction() {
    assertThat(CypherFunctionRegistry.get("apoc.coll.sum")).isInstanceOf(ApocCollSum.class);
    assertThat(CypherFunctionRegistry.get("coll.sum")).isNotInstanceOf(ApocCollSum.class);
    assertThat(CypherFunctionRegistry.get("APOC.COLL.SUM")).isInstanceOf(ApocCollSum.class);
    assertThat(FunctionRegistry.get("apoc.coll.sum")).isInstanceOf(ApocCollSum.class);
  }

  // Regression: #13797
  @Test
  void openCypherQueryAnswersNullForTheApocNameAndZeroForTheOwnName() {
    final Result row = single(database.query("opencypher",
        "RETURN apoc.coll.sum([]) AS apocEmpty, coll.sum([]) AS ownEmpty, apoc.coll.sum(range(1, 0)) AS apocEmptyRange, "
            + "apoc.coll.sum(null) AS apocNull, apoc.coll.sum([1, 2, 3]) AS apocSum, apoc.coll.sum(range(1, 10)) AS apocRange"));
    assertThat((Object) row.getProperty("apocEmpty")).isNull();
    assertThat((Object) row.getProperty("ownEmpty")).isEqualTo(0.0);
    assertThat((Object) row.getProperty("apocEmptyRange")).isNull();
    assertThat((Object) row.getProperty("apocNull")).isNull();
    assertThat((Object) row.getProperty("apocSum")).isEqualTo(6.0);
    assertThat((Object) row.getProperty("apocRange")).isEqualTo(55.0);
  }

  // Regression: #13797
  @Test
  void sqlQueryAnswersNullForTheApocNameAndZeroForTheOwnName() {
    final Result row = single(database.query("sql", "SELECT `apoc.coll.sum`([]) AS apocEmpty, `coll.sum`([]) AS ownEmpty"));
    assertThat((Object) row.getProperty("apocEmpty")).isNull();
    assertThat((Object) row.getProperty("ownEmpty")).isEqualTo(0.0);
  }

  private static Result single(final ResultSet rs) {
    try (rs) {
      assertThat(rs.hasNext()).isTrue();
      final Result row = rs.next();
      assertThat(rs.hasNext()).isFalse();
      return row;
    }
  }
}
