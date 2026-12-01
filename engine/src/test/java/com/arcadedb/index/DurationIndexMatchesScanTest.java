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
package com.arcadedb.index;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Document;
import com.arcadedb.query.opencypher.temporal.CypherDuration;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The keys of an index on a DURATION property are ordered by their components (months, days, seconds, nanoseconds), where durations
 * are ordered by average length ({@code PT24H} before {@code P1D}, {@code P31D} before {@code P1M}). A range predicate, an
 * {@code ORDER BY ... LIMIT} and a {@code min()}/{@code max()} read through that index therefore answered differently from the scan of
 * the same values: the property {@code du} below is indexed, {@code dp} holds the same values and is not.
 */
class DurationIndexMatchesScanTest extends TestHelper {
  private static final String[] VALUES = { "PT1H", "P1D", "P1M", "P30D", "P1DT-1H", "PT24H", "P31D", "PT25H", "PT-1H", "PT0S", "P1Y", "PT720H" };

  @BeforeEach
  void fixture() {
    database.command("sql", "CREATE DOCUMENT TYPE Span");
    database.command("sql", "CREATE PROPERTY Span.du DURATION");
    database.command("sql", "CREATE PROPERTY Span.dp DURATION");
    database.command("sql", "CREATE PROPERTY Span.grp STRING");
    database.command("sql", "CREATE INDEX ON Span (du) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON Span (grp, du) NOTUNIQUE");
    database.transaction(() -> {
      for (int i = 0; i < VALUES.length; i++)
        database.command("sql", "INSERT INTO Span SET id = ?, du = ?, dp = ?, grp = ?", i, VALUES[i], VALUES[i], i % 2 == 0 ? "a" : "b");
    });
  }

  @Test
  void aCompositeIndexWithADurationColumnAnswersWhatTheScanAnswers() {
    for (final String bound : VALUES)
      for (final String operator : new String[] { "<", "<=", ">", ">=" })
        assertThat(ids("SELECT id FROM Span WHERE grp = 'a' AND du " + operator + " '" + bound + "'"))
            .as("grp = 'a' AND du %s '%s'", operator, bound)
            .isEqualTo(ids("SELECT id FROM Span WHERE grp = 'a' AND dp " + operator + " '" + bound + "'"));
    for (final String direction : new String[] { "ASC", "DESC" })
      assertThat(orderedIds("SELECT id FROM Span WHERE grp = 'a' ORDER BY du " + direction + " LIMIT 3"))
          .as("grp = 'a' ORDER BY du %s LIMIT 3", direction)
          .isEqualTo(orderedIds("SELECT id FROM Span WHERE grp = 'a' ORDER BY dp " + direction + " LIMIT 3"));
  }

  /**
   * Only the order of a DURATION key differs from the order of its values: an equality on the leading column of a composite index
   * that holds one is a prefix lookup whose rows are right, and keeps the index.
   */
  @Test
  void aPrefixLookupOnACompositeIndexWithADurationColumnStillUsesTheIndex() {
    assertThat(plan("SELECT id FROM Span WHERE grp = 'a'")).contains("FETCH FROM INDEX");
    assertThat(ids("SELECT id FROM Span WHERE grp = 'a'")).containsExactly(0, 2, 4, 6, 8, 10);
  }

  @Test
  void rangesAndSortsOnTheDurationKeyAreNotServedByTheIndex() {
    assertThat(plan("SELECT id FROM Span WHERE du < 'P1D'")).doesNotContain("FETCH FROM INDEX");
    assertThat(plan("SELECT id FROM Span WHERE du BETWEEN 'PT1H' AND 'P1D'")).doesNotContain("FETCH FROM INDEX");
    assertThat(plan("SELECT id FROM Span ORDER BY du LIMIT 3")).doesNotContain("FETCH FROM INDEX");
    // the leading column of the composite index still bounds the walk, the DURATION range is checked on what it returns
    assertThat(plan("SELECT id FROM Span WHERE grp = 'a' AND du < 'P1D'")).contains("FETCH FROM INDEX Span[grp,du]");
  }

  /**
   * openCypher already kept DURATION out of the index-ordered key types and refuses a duration range bound (#9348): ORDER BY,
   * min() and max() over an indexed DURATION property answer as over an unindexed one.
   */
  @Test
  void cypherOrderByMinAndMaxAnswerWhatTheScanAnswers() {
    database.command("sql", "CREATE VERTEX TYPE SpanV");
    database.command("sql", "CREATE PROPERTY SpanV.du DURATION");
    database.command("sql", "CREATE PROPERTY SpanV.dp DURATION");
    database.command("sql", "CREATE INDEX ON SpanV (du) NOTUNIQUE");
    database.transaction(() -> {
      for (int i = 0; i < VALUES.length; i++)
        database.command("sql", "CREATE VERTEX SpanV SET id = ?, du = ?, dp = ?", i, VALUES[i], VALUES[i]);
    });
    for (final String direction : new String[] { "ASC", "DESC" })
      assertThat(cypherIds("MATCH (s:SpanV) RETURN s.id AS id ORDER BY s.du " + direction + " LIMIT 5"))
          .as("ORDER BY s.du %s LIMIT 5", direction)
          .isEqualTo(cypherIds("MATCH (s:SpanV) RETURN s.id AS id ORDER BY s.dp " + direction + " LIMIT 5"));
    for (final String function : new String[] { "min", "max" })
      assertThat(cypherSingle("MATCH (s:SpanV) RETURN " + function + "(s.du) AS v"))
          .as(function)
          .isEqualTo(cypherSingle("MATCH (s:SpanV) RETURN " + function + "(s.dp) AS v"));
  }

  private List<Integer> cypherIds(final String cypher) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet result = database.query("opencypher", cypher)) {
      while (result.hasNext())
        ids.add(((Number) result.next().getProperty("id")).intValue());
    }
    return ids;
  }

  private String cypherSingle(final String cypher) {
    try (final ResultSet result = database.query("opencypher", cypher)) {
      return String.valueOf(result.next().<Object>getProperty("v"));
    }
  }

  @Test
  void theIndexCanStillBeReadAsATarget() {
    assertThat(count("SELECT FROM index:`Span[du]`")).isEqualTo(VALUES.length);
    assertThat(count("SELECT FROM index:`Span[du]` WHERE key = 'PT1H'")).isEqualTo(1);
  }

  @Test
  void theJavaSelectApiAnswersWhatTheScanAnswers() {
    for (final String bound : VALUES) {
      final CypherDuration value = CypherDuration.parse(bound);
      assertThat(nativeIds(database.select().fromType("Span").where().property("du").lt().value(value).documents()))
          .as("du < '%s'", bound)
          .isEqualTo(nativeIds(database.select().fromType("Span").where().property("dp").lt().value(value).documents()));
      assertThat(nativeIds(database.select().fromType("Span").where().property("du").ge().value(value).documents()))
          .as("du >= '%s'", bound)
          .isEqualTo(nativeIds(database.select().fromType("Span").where().property("dp").ge().value(value).documents()));
    }
  }

  private static List<Integer> nativeIds(final Iterator<Document> documents) {
    final List<Integer> ids = new ArrayList<>();
    while (documents.hasNext())
      ids.add(documents.next().getInteger("id"));
    ids.sort(Integer::compare);
    return ids;
  }

  private long count(final String sql) {
    try (final ResultSet result = database.query("sql", sql)) {
      return result.stream().count();
    }
  }

  @Test
  void rangePredicatesAnswerWhatTheScanAnswers() {
    for (final String bound : VALUES)
      for (final String operator : new String[] { "<", "<=", ">", ">=" })
        assertThat(ids("SELECT id FROM Span WHERE du " + operator + " '" + bound + "'"))
            .as("du %s '%s'", operator, bound)
            .isEqualTo(ids("SELECT id FROM Span WHERE dp " + operator + " '" + bound + "'"));
  }

  @Test
  void betweenAnswersWhatTheScanAnswers() {
    for (final String from : VALUES)
      for (final String to : VALUES)
        assertThat(ids("SELECT id FROM Span WHERE du BETWEEN '" + from + "' AND '" + to + "'"))
            .as("du BETWEEN '%s' AND '%s'", from, to)
            .isEqualTo(ids("SELECT id FROM Span WHERE dp BETWEEN '" + from + "' AND '" + to + "'"));
  }

  @Test
  void orderByWithALimitAnswersTheOrderOfTheScan() {
    for (final String direction : new String[] { "ASC", "DESC" })
      for (final int limit : new int[] { 3, 12 })
        assertThat(orderedIds("SELECT id FROM Span ORDER BY du " + direction + " LIMIT " + limit))
            .as("ORDER BY du %s LIMIT %d", direction, limit)
            .isEqualTo(orderedIds("SELECT id FROM Span ORDER BY dp " + direction + " LIMIT " + limit));
  }

  @Test
  void theEndsAreTheEndsOfTheScan() {
    assertThat(single("SELECT max(du) AS v FROM Span")).isEqualTo(single("SELECT max(dp) AS v FROM Span"));
    assertThat(single("SELECT min(du) AS v FROM Span")).isEqualTo(single("SELECT min(dp) AS v FROM Span"));
  }

  @Test
  void aWholeKeyLookupStillUsesTheIndex() {
    assertThat(plan("SELECT id FROM Span WHERE du = 'PT1H'")).contains("FETCH FROM INDEX");
    assertThat(ids("SELECT id FROM Span WHERE du = 'PT1H'")).isEqualTo(ids("SELECT id FROM Span WHERE dp = 'PT1H'"));
    assertThat(ids("SELECT id FROM Span WHERE du IN ['PT1H', 'P1M', 'P30D']")).isEqualTo(ids("SELECT id FROM Span WHERE dp IN ['PT1H', 'P1M', 'P30D']"));
  }

  private List<Integer> ids(final String sql) {
    final List<Integer> ids = orderedIds(sql);
    ids.sort(Integer::compare);
    return ids;
  }

  private List<Integer> orderedIds(final String sql) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet result = database.query("sql", sql)) {
      while (result.hasNext())
        ids.add(((Number) result.next().getProperty("id")).intValue());
    }
    return ids;
  }

  private String single(final String sql) {
    try (final ResultSet result = database.query("sql", sql)) {
      return String.valueOf(result.next().<Object>getProperty("v"));
    }
  }

  private String plan(final String sql) {
    try (final ResultSet result = database.query("sql", "EXPLAIN " + sql)) {
      return result.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }
}
