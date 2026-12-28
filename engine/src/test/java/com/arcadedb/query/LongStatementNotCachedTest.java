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
package com.arcadedb.query;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.literal.LiteralParameterizer;
import com.arcadedb.query.opencypher.query.CypherPlanCache;
import com.arcadedb.query.opencypher.query.CypherStatementCache;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.ExecutionPlanCache;
import com.arcadedb.query.sql.parser.StatementCache;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A statement whose text is longer than {@link LiteralParameterizer#MAX_CACHED_TEXT_LENGTH} characters is parsed and planned
 * for each execution: neither the statement caches nor the plan caches keep anything of it. Shorter texts are cached, as long as the
 * texts one cache holds stay within {@link LiteralParameterizer#MAX_CACHED_TEXT_TOTAL} characters.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class LongStatementNotCachedTest extends TestHelper {
  private static final int MAX = LiteralParameterizer.MAX_CACHED_TEXT_LENGTH;

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.getSchema().createVertexType("Article");
      database.newVertex("Article").set("a", 1).save();
    });
  }

  @Test
  void aLongSqlStatementIsAnsweredAndNotCached() {
    final String text = "SELECT " + "a,".repeat(MAX / 2) + "a FROM Article";
    assertThat(text.length()).isGreaterThan(MAX);

    for (int i = 0; i < 2; i++)
      try (final ResultSet rs = database.query("sql", text)) {
        assertThat(rs.next().<Integer>getProperty("a")).isEqualTo(1);
      }

    assertThat(sql().contains(text)).isFalse();
    assertThat(sql().get(text)).isNotNull();
    assertThat(sql().contains(text)).isFalse();
    assertThat(sqlPlans().contains(text)).isFalse();
    assertThat(sqlPlans().size()).isZero();
  }

  @Test
  void aSqlStatementAtTheLimitIsCachedAndOneCharacterMoreIsNot() {
    final String atTheLimit = padded("SELECT a FROM Article", MAX);
    database.query("sql", atTheLimit).close();
    assertThat(sql().contains(atTheLimit)).isTrue();
    assertThat(sqlPlans().contains(atTheLimit)).isTrue();

    sqlPlans().invalidate();
    final String overTheLimit = padded("SELECT a FROM Article", MAX + 1);
    database.query("sql", overTheLimit).close();
    assertThat(sql().contains(overTheLimit)).isFalse();
    assertThat(sqlPlans().size()).isZero();
  }

  @Test
  void aLongSqlStatementWithValuesWrittenInLeavesNothingCached() {
    final String value = "v".repeat(MAX);
    // the second text of a shape is the one the literal extraction would share: a long one never takes that path
    for (int i = 0; i < 3; i++) {
      final String text = "SELECT '" + value + i + "' AS s FROM Article";
      try (final ResultSet rs = database.query("sql", text)) {
        assertThat(rs.next().<String>getProperty("s")).isEqualTo(value + i);
      }
      assertThat(sql().contains(text)).isFalse();
      assertThat(sql().contains(sql().getParameterized(text).cacheKey())).isFalse();
    }
    assertThat(sqlPlans().size()).isZero();
  }

  @Test
  void aSqlTextWhoseGeneratedKeyPassesTheLimitIsCachedOnlyUnderItsOwnText() {
    // each generated parameter name is longer than the digit it replaces, so the key of this shape is longer than the text
    final String first = padded("SELECT FROM Article WHERE a IN [" + "1,".repeat(100) + "1]", MAX - 10);
    final String second = first.replace('1', '2');
    database.query("sql", first).close();
    database.query("sql", second).close();
    database.query("sql", second).close();

    assertThat(sql().contains(second)).isTrue();
    assertThat(sql().getParameterized(second).cacheKey().length()).isLessThanOrEqualTo(MAX);
  }

  @Test
  void aLongSqlScriptLeavesNoPlanCached() {
    final String script = padded("SELECT a FROM Article;", MAX + 1);
    try (final ResultSet rs = database.command("sqlscript", script)) {
      assertThat(rs.next().<Integer>getProperty("a")).isEqualTo(1);
    }
    assertThat(sqlPlans().size()).isZero();
  }

  @Test
  void aLongCypherStatementIsAnsweredAndNotCached() {
    final String text = padded("MATCH (n:Article) RETURN n.a AS a", MAX + 1);

    for (int i = 0; i < 2; i++)
      try (final ResultSet rs = database.query("opencypher", text)) {
        assertThat(rs.next().<Integer>getProperty("a")).isEqualTo(1);
      }

    assertThat(cypher().contains(text)).isFalse();
    cypher().getAsWritten(text);
    assertThat(cypher().contains(text)).isFalse();
    assertThat(cypherPlans().contains(text)).isFalse();
    assertThat(cypherPlans().size()).isZero();
  }

  @Test
  void aLongCypherStatementWithASubqueryLeavesNoPlanCached() {
    final String text = padded("MATCH (n:Article) RETURN COUNT { MATCH (m:Article) RETURN m } AS c", MAX + 1);
    try (final ResultSet rs = database.query("opencypher", text)) {
      assertThat(rs.next().<Long>getProperty("c")).isEqualTo(1L);
    }
    assertThat(cypherPlans().size()).isZero();
  }

  @Test
  void aCypherStatementAtTheLimitIsCached() {
    final String text = padded("MATCH (n:Article) RETURN n.a AS a", MAX);
    database.query("opencypher", text).close();
    assertThat(cypher().contains(text)).isTrue();
    assertThat(cypherPlans().contains(text)).isTrue();
  }

  /**
   * The entries of one cache add up to a number of characters that depends on the heap, whatever their number. Each text is run
   * twice, so its entry is one the cache protects.
   */
  @Test
  void theTextsASqlCacheHoldsAreBoundedTogether() {
    final List<String> texts = distinctTexts("SELECT a AS b%d FROM Article");
    for (final String text : texts)
      for (int i = 0; i < 2; i++)
        try (final ResultSet rs = database.query("sql", text)) {
          assertThat(rs.hasNext()).isTrue();
        }

    assertThat(heldBy(texts, sql()::contains)).isPositive().isLessThanOrEqualTo(LiteralParameterizer.MAX_CACHED_TEXT_TOTAL);
    assertThat(heldBy(texts, sqlPlans()::contains)).isPositive().isLessThanOrEqualTo(LiteralParameterizer.MAX_CACHED_TEXT_TOTAL);
    // the last text is the one the plan cache keeps
    assertThat(sqlPlans().contains(texts.getLast())).isTrue();
  }

  @Test
  void theTextsAnOpenCypherCacheHoldsAreBoundedTogether() {
    final List<String> texts = distinctTexts("MATCH (n:Article) RETURN n.a AS b%d");
    for (final String text : texts)
      for (int i = 0; i < 2; i++)
        try (final ResultSet rs = database.query("opencypher", text)) {
          assertThat(rs.hasNext()).isTrue();
        }

    assertThat(heldBy(texts, cypher()::contains)).isPositive().isLessThanOrEqualTo(LiteralParameterizer.MAX_CACHED_TEXT_TOTAL);
    assertThat(heldBy(texts, cypherPlans()::contains)).isPositive().isLessThanOrEqualTo(LiteralParameterizer.MAX_CACHED_TEXT_TOTAL);
  }

  /** The plan of a subquery body is cached by the body, and counts for the text of the body. */
  @Test
  void thePlansOfSubqueryBodiesCountForTheirText() {
    final int bodyLength = 60_000;
    final int bodies = (int) Math.min(250, LiteralParameterizer.MAX_CACHED_TEXT_TOTAL / bodyLength + 5);
    Assumptions.assumeTrue(LiteralParameterizer.MAX_CACHED_TEXT_TOTAL / bodyLength < 240, "the heap holds every body");
    for (int i = 0; i < bodies; i++)
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (n:Article) RETURN COUNT { MATCH (m:Article) " + "/*" + "x".repeat(bodyLength) + "*/ RETURN m.a AS b" + i + " } AS c" + i)) {
        assertThat(rs.next().<Long>getProperty("c" + i)).isEqualTo(1L);
      }
    // each statement leaves two plans, its own and the one of its body, of about the same length
    assertThat((long) cypherPlans().size() * bodyLength).isLessThanOrEqualTo(LiteralParameterizer.MAX_CACHED_TEXT_TOTAL);
  }

  /** Texts of 60,000 characters, more than a cache may hold by their total. */
  private static List<String> distinctTexts(final String statement) {
    final int length = 60_000;
    final int count = (int) (LiteralParameterizer.MAX_CACHED_TEXT_TOTAL / length) + 10;
    Assumptions.assumeTrue(count < 280, "the heap holds as many texts as the number of entries allows");
    final List<String> texts = new ArrayList<>(count);
    for (int i = 0; i < count; i++)
      texts.add(padded(statement.formatted(i), length));
    return texts;
  }

  private static long heldBy(final List<String> texts, final Predicate<String> cache) {
    return texts.stream().filter(cache).mapToLong(String::length).sum();
  }

  /** The statement padded with a trailing comment to exactly {@code length} characters. */
  private static String padded(final String statement, final int length) {
    return statement + " /*" + "x".repeat(length - statement.length() - 5) + "*/";
  }

  private StatementCache sql() {
    return ((DatabaseInternal) database).getStatementCache();
  }

  private ExecutionPlanCache sqlPlans() {
    return ((DatabaseInternal) database).getExecutionPlanCache();
  }

  private CypherStatementCache cypher() {
    return ((DatabaseInternal) database).getCypherStatementCache();
  }

  private CypherPlanCache cypherPlans() {
    return ((DatabaseInternal) database).getCypherPlanCache();
  }
}
