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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Two parallel LIGHTWEIGHT edges of one type over the same ordered pair of vertices (twins) share one RID, the triple (type,
 * out, in), but they are two relationships, as they are for openCypher (#9573, #10008) and for SQL {@code DISTINCT} (#12132).
 * SQL MATCH used to compare them by RID: a hop back to an edge alias already bound matched both twins, {@code <> $matched.e}
 * dropped both and {@code count(DISTINCT e)} counted one (issue #14858). Every query must answer as it does for the same
 * shape of regular edges.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14858MatchLightweightTwinsTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE X");
    database.command("sql", "CREATE VERTEX TYPE Y");
    database.command("sql", "CREATE EDGE TYPE L LIGHTWEIGHT");
    database.command("sql", "CREATE EDGE TYPE R");
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX X SET n = 0");
      database.command("sql", "CREATE VERTEX Y SET n = 9");
      for (final String type : new String[] { "L", "L", "R", "R" })
        database.command("sql", "CREATE EDGE " + type + " FROM (SELECT FROM X) TO (SELECT FROM Y)");
    });
  }

  @ParameterizedTest
  @ValueSource(strings = { "L", "R" })
  void eachTwinIsOneMatch(final String type) {
    assertThat(count("MATCH {type:X, as:a}.outE('" + type + "'){as:e}.inV(){as:b} RETURN count(*) AS n")).isEqualTo(2L);
  }

  @ParameterizedTest
  @ValueSource(strings = { "L", "R" })
  void aHopBackToTheBoundEdgeMatchesThatEdgeOnly(final String type) {
    assertThat(count("MATCH {type:X, as:a}.outE('" + type + "'){as:e}.inV(){as:b}, {as:a}.outE('" + type
        + "'){as:e} RETURN count(*) AS n")).isEqualTo(2L);
    // the same check reached from the other end of the edge
    assertThat(count("MATCH {type:X, as:a}.outE('" + type + "'){as:e}.inV(){as:b}, {as:b}.inE('" + type
        + "'){as:e} RETURN count(*) AS n")).isEqualTo(2L);
    // the plan starts from the target vertex
    assertThat(count("MATCH {type:Y, as:b}.inE('" + type + "'){as:e}.outV(){as:a}, {as:a}.outE('" + type
        + "'){as:e} RETURN count(*) AS n")).isEqualTo(2L);
  }

  @ParameterizedTest
  @ValueSource(strings = { "L", "R" })
  void theOtherTwinIsNotTheBoundEdge(final String type) {
    assertThat(count("MATCH {type:X, as:a}.outE('" + type + "'){as:e}.inV(){as:b}, {as:a}.outE('" + type
        + "'){as:e2, where:(@this <> $matched.e)}.inV(){as:b} RETURN count(*) AS n")).isEqualTo(2L);
    assertThat(count("MATCH {type:X, as:a}.outE('" + type + "'){as:e}.inV(){as:b}, {as:a}.outE('" + type
        + "'){as:e2, where:(@this = $matched.e)}.inV(){as:b} RETURN count(*) AS n")).isEqualTo(2L);
    // the reversed pattern, starting from the target
    assertThat(count("MATCH {type:Y, as:b}.inE('" + type + "'){as:e}.outV(){as:a}, {as:b}.inE('" + type
        + "'){as:e2, where:(@this <> $matched.e)}.outV(){as:a} RETURN count(*) AS n")).isEqualTo(2L);
  }

  @ParameterizedTest
  @ValueSource(strings = { "L", "R" })
  void countDistinctCountsEveryTwin(final String type) {
    assertThat(count("MATCH {type:X, as:a}.outE('" + type + "'){as:e}.inV(){as:b} RETURN count(DISTINCT e) AS n")).isEqualTo(2L);
  }

  @ParameterizedTest
  @ValueSource(strings = { "L", "R" })
  void returnDistinctKeepsEveryTwin(final String type) {
    assertThat(rows("MATCH {type:X, as:a}.outE('" + type + "'){as:e}.inV(){as:b} RETURN DISTINCT e")).isEqualTo(2L);
  }

  @ParameterizedTest
  @ValueSource(strings = { "L", "R" })
  void selectCountDistinctCountsEveryTwin(final String type) {
    assertThat(count("SELECT count(DISTINCT e) AS n FROM (SELECT outE('" + type + "') AS e FROM X UNWIND e)")).isEqualTo(2L);
  }

  @ParameterizedTest
  @ValueSource(strings = { "L", "R" })
  void groupingByTheEdgeKeepsEveryTwin(final String type) {
    assertThat(count("SELECT count(*) AS n FROM (MATCH {type:X, as:a}.outE('" + type
        + "'){as:e}.inV(){as:b} RETURN e, count(*) AS c GROUP BY e)")).isEqualTo(2L);
  }

  @ParameterizedTest
  @ValueSource(strings = { "L", "R" })
  void anOptionalEdgeReachedByTwoHopsKeepsEveryTwin(final String type) {
    assertThat(count("MATCH {type:X, as:a}, {type:Y, as:b}, {as:a}.outE('" + type + "'){as:e, optional:true}, {as:b}.inE('" + type
        + "'){as:e, optional:true} RETURN count(*) AS n")).isEqualTo(2L);
  }

  private long rows(final String query) {
    try (final ResultSet result = database.query("sql", query)) {
      return result.stream().count();
    }
  }

  private long count(final String query) {
    try (final ResultSet result = database.query("sql", query)) {
      return ((Number) result.next().getProperty("n")).longValue();
    }
  }
}
