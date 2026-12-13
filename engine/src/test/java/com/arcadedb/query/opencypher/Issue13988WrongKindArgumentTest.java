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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13988: {@code apoc.convert.toSet()}, {@code apoc.convert.toMap()}, {@code point.distance()} and {@code point.withinBBox()}
 * of a value of the wrong kind answer what Neo4j + APOC answer (the one-element list, or {@code null}) instead of refusing it with
 * a type or argument error. The values come through {@code WITH} so they are read at run time, as in the report.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13988WrongKindArgumentTest extends TestHelper {
  private static final String POINT = "point({x: 1, y: 2})";

  @BeforeEach
  void createData() {
    database.command("sql", "CREATE VERTEX TYPE T13988 IF NOT EXISTS");
    database.transaction(() -> database.command("opencypher", "CREATE (:T13988 {name: 'a'})"));
  }

  private Object value(final String query) {
    try (final ResultSet result = database.query("opencypher", query)) {
      final Result row = result.next();
      return row.getProperty("v");
    }
  }

  @Test
  void toSetWrapsASingleValueInAList() {
    assertThat(value("WITH 5 AS x RETURN apoc.convert.toSet(x) AS v")).isEqualTo(List.of(5L));
    assertThat(value("WITH 'abc' AS x RETURN apoc.convert.toSet(x) AS v")).isEqualTo(List.of("abc"));
    assertThat(value("WITH {a: 1} AS x RETURN apoc.convert.toSet(x) AS v")).isEqualTo(List.of(Map.of("a", 1L)));
    assertThat(value("WITH true AS x RETURN apoc.convert.toSet(x) AS v")).isEqualTo(List.of(true));
    assertThat((List<?>) value("MATCH (n:T13988) RETURN apoc.convert.toSet(n) AS v")).hasSize(1);
  }

  @Test
  void toSetOfAListStillRemovesDuplicates() {
    assertThat(value("WITH [1, 2, 1, 1.0, 'a', 'a'] AS x RETURN apoc.convert.toSet(x) AS v")).isEqualTo(List.of(1L, 2L, "a"));
    assertThat(value("WITH null AS x RETURN apoc.convert.toSet(x) AS v")).isNull();
  }

  @Test
  void toMapOfAValueThatIsNoMapIsNull() {
    assertThat(value("WITH 'abc' AS x RETURN apoc.convert.toMap(x) AS v")).isNull();
    assertThat(value("WITH 5 AS x RETURN apoc.convert.toMap(x) AS v")).isNull();
    assertThat(value("WITH 1.5 AS x RETURN apoc.convert.toMap(x) AS v")).isNull();
    assertThat(value("WITH [1, 2] AS x RETURN apoc.convert.toMap(x) AS v")).isNull();
    assertThat(value("WITH true AS x RETURN apoc.convert.toMap(x) AS v")).isNull();
  }

  @Test
  @SuppressWarnings("unchecked")
  void toMapOfAMapOrANodeStillConverts() {
    assertThat(value("WITH {a: 1} AS x RETURN apoc.convert.toMap(x) AS v")).isEqualTo(Map.of("a", 1L));
    assertThat((Map<String, Object>) value("MATCH (n:T13988) RETURN apoc.convert.toMap(n) AS v")).containsEntry("name", "a");
  }

  @Test
  void distanceOfAValueThatIsNoPointIsNull() {
    for (final String x : List.of("5", "'abc'", "true", "[1, 2]", "date('2024-01-01')", "{a: 1}", "{x: 'a', y: 2}")) {
      assertThat(value("WITH " + x + " AS x RETURN point.distance(x, " + POINT + ") AS v")).as(x).isNull();
      assertThat(value("WITH " + x + " AS x RETURN point.distance(" + POINT + ", x) AS v")).as(x).isNull();
    }
    assertThat(value("MATCH (n:T13988) RETURN point.distance(n, " + POINT + ") AS v")).isNull();
  }

  @Test
  void distanceOfTwoPointsStillAnswers() {
    assertThat(value("RETURN point.distance(point({x: 0, y: 0}), point({x: 3, y: 4})) AS v")).isEqualTo(5.0);
    assertThat(value("RETURN distance(point({x: 0, y: 0}), point({x: 3, y: 4})) AS v")).isEqualTo(5.0);
  }

  @Test
  void withinBBoxOfAValueThatIsNoPointIsNull() {
    for (final String x : List.of("5", "'abc'", "true", "[1, 2]", "date('2024-01-01')", "{a: 1}", "{x: 'a', y: 2}")) {
      assertThat(value("WITH " + x + " AS x RETURN point.withinBBox(x, " + POINT + ", " + POINT + ") AS v")).as(x).isNull();
      assertThat(value("WITH " + x + " AS x RETURN point.withinBBox(" + POINT + ", x, " + POINT + ") AS v")).as(x).isNull();
      assertThat(value("WITH " + x + " AS x RETURN point.withinBBox(" + POINT + ", " + POINT + ", x) AS v")).as(x).isNull();
    }
    assertThat(value("MATCH (n:T13988) RETURN point.withinBBox(n, " + POINT + ", " + POINT + ") AS v")).isNull();
  }

  /**
   * Neo4j refuses a point function argument whose type the query text gives, before the query runs: only the value that
   * arrives at run time answers null. A map literal is a point here and stays accepted, as a null literal does.
   */
  @Test
  void aLiteralThatIsNoPointIsStillRefusedBeforeTheQueryRuns() {
    for (final String x : List.of("5", "1.5", "'abc'", "true", "[1, 2]")) {
      assertThatThrownBy(() -> value("RETURN point.distance(" + x + ", " + POINT + ") AS v")).as(x)
          .isInstanceOf(CommandSemanticException.class).hasMessageContaining("point.distance() expects a POINT");
      assertThatThrownBy(() -> value("RETURN point.withinBBox(" + POINT + ", " + POINT + ", " + x + ") AS v")).as(x)
          .isInstanceOf(CommandSemanticException.class).hasMessageContaining("point.withinBBox() expects a POINT");
    }
    assertThat(value("RETURN point.distance(null, " + POINT + ") AS v")).isNull();
    assertThat(value("RETURN point.distance({x: 1, y: 6}, " + POINT + ") AS v")).isEqualTo(4.0);
    assertThat(value("RETURN point.withinBBox({x: 1, y: 2}, {x: 0, y: 0}, " + POINT + ") AS v")).isEqualTo(true);
    // a parameter is a run-time value
    try (final ResultSet result = database.query("opencypher", "RETURN point.distance($x, " + POINT + ") AS v", Map.of("x", 5))) {
      assertThat(result.next().<Object>getProperty("v")).isNull();
    }
  }

  @Test
  void withinBBoxOfPointsStillAnswers() {
    assertThat(value("RETURN point.withinBBox(point({x: 1, y: 1}), point({x: 0, y: 0}), point({x: 2, y: 2})) AS v")).isEqualTo(true);
    assertThat(value("RETURN point.withinBBox(point({x: 3, y: 1}), point({x: 0, y: 0}), point({x: 2, y: 2})) AS v")).isEqualTo(false);
  }
}
