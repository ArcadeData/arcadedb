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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.query.sql.parser.BooleanExpression;
import com.arcadedb.query.sql.parser.ContainsCondition;
import com.arcadedb.query.sql.parser.Modifier;
import com.arcadedb.query.sql.parser.OrBlock;
import com.arcadedb.query.sql.parser.SimpleNode;
import com.arcadedb.query.sql.parser.Statement;
import com.arcadedb.query.sql.parser.SubQueryCollector;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.function.BiPredicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #12344: a collection filter applied through a traversal, {@code out('OF_RECORD')[status = :status ...]}, was
 * evaluated once per row even when thousands of rows reach the same few records. {@link FilterVerdictCache} remembers
 * the verdict per record for one execution. Every test that expects hits also checks every row, because the failure a
 * verdict cache can introduce is a row answered with another record's, another condition's or a stale verdict.
 * <p>
 * The fixture is the shape from the issue, scaled down: {@code RECORDS} records with {@code CHUNKS_PER_RECORD} chunks
 * each, and a caller that sees one record in {@code VISIBLE_EVERY}.
 */
class FilterVerdictCacheTest extends TestHelper {
  private static final int RECORDS           = 30;
  private static final int CHUNKS_PER_RECORD = 10;
  private static final int VISIBLE_EVERY     = 5;

  private static final String FILTER    = "deleted_at IS NULL AND status = :status AND partition IN :partitions "
      + "AND coalesce(access_principals, []) CONTAINSANY :principals";
  private static final String TRAVERSAL = "out('OF_RECORD')[" + FILTER + "].size() > 0";
  private static final String ISSUE_QUERY =
      "SELECT external_id FROM Chunk WHERE SEARCH_INDEX('Chunk[text]', :terms) = true AND deleted_at IS NULL AND " + TRAVERSAL
          + " LIMIT 1001";

  @Override
  protected void beginTest() {
    database.command("sqlscript", """
        CREATE VERTEX TYPE Record;
        CREATE PROPERTY Record.external_id STRING;
        CREATE PROPERTY Record.status STRING;
        CREATE PROPERTY Record.partition STRING;
        CREATE PROPERTY Record.access_principals LIST OF STRING;
        CREATE PROPERTY Record.deleted_at DATETIME;
        CREATE VERTEX TYPE Chunk;
        CREATE PROPERTY Chunk.external_id STRING;
        CREATE PROPERTY Chunk.text STRING;
        CREATE PROPERTY Chunk.deleted_at DATETIME;
        CREATE INDEX ON Chunk (text) FULL_TEXT;
        CREATE EDGE TYPE OF_RECORD;
        """).close();

    database.transaction(() -> {
      for (int r = 0; r < RECORDS; r++) {
        final boolean visible = r % VISIBLE_EVERY == 0;
        final var record = database.newVertex("Record").set("external_id", recordId(r), "status", "completed", "partition",
            visible ? "p0" : "p1", "access_principals", List.of(visible ? "g0" : "g1")).save();
        for (int c = 0; c < CHUNKS_PER_RECORD; c++)
          database.newVertex("Chunk").set("external_id", recordId(r) + "-C" + c, "text", "account w" + c).save()
              .newEdge("OF_RECORD", record).save();
      }
    });
  }

  private static String recordId(final int r) {
    return "R%03d".formatted(r);
  }

  private static Map<String, Object> issueParams() {
    final Map<String, Object> params = new HashMap<>();
    params.put("terms", "+(account)");
    params.put("status", "completed");
    params.put("partitions", List.of("p0"));
    params.put("principals", List.of("g0"));
    return params;
  }

  private static TreeSet<String> expectedVisibleChunks() {
    final TreeSet<String> expected = new TreeSet<>();
    for (int r = 0; r < RECORDS; r += VISIBLE_EVERY)
      for (int c = 0; c < CHUNKS_PER_RECORD; c++)
        expected.add(recordId(r) + "-C" + c);
    return expected;
  }

  @Test
  void issueShapeEvaluatesTheFilterOncePerDistinctRecord() {
    database.transaction(() -> {
      final ResultSet rs = database.query("sql", ISSUE_QUERY, issueParams());
      final TreeSet<String> ids = new TreeSet<>();
      while (rs.hasNext())
        ids.add(rs.next().getProperty("external_id"));

      assertThat(ids).isEqualTo(expectedVisibleChunks());

      final FilterVerdictCache cache = verdictCache(rs);
      assertThat(cache).as("verdict cache in use").isNotNull();
      assertThat(cache.getMisses()).as("one evaluation per distinct record").isEqualTo(RECORDS);
      assertThat(cache.getHits()).isEqualTo(RECORDS * CHUNKS_PER_RECORD - RECORDS);
      assertThat(cache.size()).isEqualTo(RECORDS);
      rs.close();
    });
  }

  @Test
  void resultIsTheSameWithTheCacheDisabled() {
    final List<String> cached = runIssueQuery();
    database.getConfiguration().setValue(GlobalConfiguration.SQL_FILTER_VERDICT_CACHE_SIZE, 0);
    try {
      database.transaction(() -> {
        final ResultSet rs = database.query("sql", ISSUE_QUERY, issueParams());
        final List<String> ids = new ArrayList<>();
        while (rs.hasNext())
          ids.add(rs.next().getProperty("external_id"));
        assertThat(ids).isEqualTo(cached);
        assertThat(verdictCache(rs)).as("disabled by configuration").isNull();
        rs.close();
      });
    } finally {
      database.getConfiguration().setValue(GlobalConfiguration.SQL_FILTER_VERDICT_CACHE_SIZE,
          GlobalConfiguration.SQL_FILTER_VERDICT_CACHE_SIZE.getDefValue());
    }
  }

  /**
   * A full cache stops remembering but keeps answering: the records past the limit are evaluated every time, and every row
   * still gets its own verdict.
   */
  @Test
  void aFullCacheStillAnswersEveryRow() {
    database.getConfiguration().setValue(GlobalConfiguration.SQL_FILTER_VERDICT_CACHE_SIZE, 3);
    try {
      database.transaction(() -> {
        final ResultSet rs = database.query("sql", ISSUE_QUERY, issueParams());
        final TreeSet<String> ids = new TreeSet<>();
        while (rs.hasNext())
          ids.add(rs.next().getProperty("external_id"));
        assertThat(ids).isEqualTo(expectedVisibleChunks());
        assertThat(verdictCache(rs).size()).isEqualTo(3);
        rs.close();
      });
    } finally {
      database.getConfiguration().setValue(GlobalConfiguration.SQL_FILTER_VERDICT_CACHE_SIZE,
          GlobalConfiguration.SQL_FILTER_VERDICT_CACHE_SIZE.getDefValue());
    }
  }

  /**
   * Two filters over the same records in one statement: a verdict is the verdict of ONE condition, so the second filter
   * must not be answered with the first one's.
   */
  @Test
  void twoFiltersOnTheSameRecordsKeepTheirOwnVerdicts() {
    database.transaction(() -> {
      final ResultSet rs = database.query("sql",
          "SELECT external_id FROM Chunk WHERE out('OF_RECORD')[partition = 'p0'].size() > 0 AND out('OF_RECORD')[partition = 'p1'].size() = 0");
      final TreeSet<String> ids = new TreeSet<>();
      while (rs.hasNext())
        ids.add(rs.next().getProperty("external_id"));
      assertThat(ids).isEqualTo(expectedVisibleChunks());

      final FilterVerdictCache cache = verdictCache(rs);
      assertThat(cache.getMisses()).as("one evaluation per distinct record and condition").isEqualTo(RECORDS + RECORDS / VISIBLE_EVERY);
      rs.close();
    });
  }

  /**
   * A condition that compares the record with the ROW ({@code $current}) has a verdict per row, not per record: it is not
   * cached, and every row is answered against its own value.
   */
  @Test
  void aConditionReadingTheRowIsNotCached() {
    database.transaction(() -> {
      // EVERY CHUNK OF A VISIBLE RECORD COPIES THE PARTITION, BUT ONLY THE FIRST CHUNK OF EVERY OTHER RECORD
      database.command("sql", "UPDATE Chunk SET partition = out('OF_RECORD')[0].partition WHERE external_id LIKE '%-C0'").close();
      database.command("sql", "UPDATE Chunk SET partition = 'p0' WHERE partition IS NULL AND out('OF_RECORD')[0].partition = 'p0'").close();

      final ResultSet rs = database.query("sql", "SELECT external_id FROM Chunk WHERE out('OF_RECORD')[partition = $current.partition].size() > 0");
      final TreeSet<String> ids = new TreeSet<>();
      while (rs.hasNext())
        ids.add(rs.next().getProperty("external_id"));

      final TreeSet<String> expected = expectedVisibleChunks();
      for (int r = 0; r < RECORDS; r++)
        expected.add(recordId(r) + "-C0");
      assertThat(ids).isEqualTo(expected);
      final FilterVerdictCache cache = verdictCache(rs);
      assertThat(cache == null || cache.size() == 0).as("nothing remembered for a row-dependent condition").isTrue();
      rs.close();
    });
  }

  /**
   * The result set is lazy, so a caller can change the database between two {@code next()} calls. A record whose verdict
   * was already remembered must be evaluated again for the next row that reaches it: here the change is committed by its
   * own transaction, so the records the query reads afterwards are stored ones, and only the modification counter tells
   * the cache that its verdicts are stale.
   */
  @Test
  void aChangeCommittedWhileIteratingIsSeenByTheNextRowReachingTheSameRecord() {
    // NO ORDER BY: SORTING WOULD DRAIN EVERY ROW, AND SO EVERY FILTER, BEFORE THE FIRST next() RETURNS
    final ResultSet rs = database.query("sql", "SELECT external_id FROM Chunk WHERE out('OF_RECORD')[status = 'completed'].size() > 0");
    assertThat(rs.hasNext()).isTrue();
    rs.next();
    assertThat(verdictCache(rs).size()).as("the first row's record is remembered").isEqualTo(1);

    database.transaction(() -> database.command("sql", "UPDATE Record SET status = 'archived'").close());

    int after = 0;
    while (rs.hasNext()) {
      rs.next();
      ++after;
    }
    assertThat(after).as("no row is answered with the verdict taken before the update").isZero();
    rs.close();
  }

  /** The same change made inside the transaction that runs the query. */
  @Test
  void aChangeMadeInTheSameTransactionWhileIteratingIsSeenByTheNextRow() {
    database.transaction(() -> {
      final ResultSet rs = database.query("sql", "SELECT external_id FROM Chunk WHERE out('OF_RECORD')[status = 'completed'].size() > 0");
      assertThat(rs.hasNext()).isTrue();
      rs.next();
      database.command("sql", "UPDATE Record SET status = 'archived'").close();
      int after = 0;
      while (rs.hasNext()) {
        rs.next();
        ++after;
      }
      assertThat(after).as("no row is answered with the verdict taken before the update").isZero();
      rs.close();
    });
  }

  @Test
  void staticCheckAdmitsTheIssueShapeAndRejectsRowDependentConditions() {
    assertThat(isCacheable(FILTER)).isTrue();
    assertThat(isCacheable("name.toUpperCase() = 'A' AND tags.size() > 0")).isTrue();
    assertThat(isCacheable("name.left(2) = 'ab'")).as("a method whose arguments are literals").isTrue();
    assertThat(isCacheable("out('E')[x = 1].size() > 0")).as("a nested traversal filter").isTrue();

    assertThat(isCacheable("partition = $current.partition")).as("reads the row").isFalse();
    assertThat(isCacheable("partition = $parent.$current.partition")).as("reads the outer row").isFalse();
    assertThat(isCacheable("partition = $p")).as("reads a LET variable").isFalse();
    assertThat(isCacheable("name.left(len) = 'ab'")).as("a method argument is evaluated against the row").isFalse();
    assertThat(isCacheable("name.left(abs(-2)) = 'ab'")).as("a method argument calls a function").isFalse();
    assertThat(isCacheable("partition IN (SELECT partition FROM Record)")).as("a subquery").isFalse();
    assertThat(isCacheable("x = randomInt(10)")).as("a non-repeatable function").isFalse();
    assertThat(isCacheable("x = myUserFunction(1)")).as("a user-defined function").isFalse();
  }

  /**
   * Issue #13963: the parenthesized condition of {@code CONTAINS}, {@code CONTAINSANY} and {@code CONTAINSALL} is applied
   * to every item of a collection, as the bracketed filter is, and remembers its verdicts the same way: one evaluation per
   * distinct record, every row still answered right. {@code CONTAINSVALUE (condition)} does too, but the parser does not
   * build that form yet (#14957): {@code ContainsValueConditionVerdictCacheTest} drives it on the AST.
   */
  @ParameterizedTest
  @ValueSource(strings = { "out('OF_RECORD') CONTAINS (%s)", "out('OF_RECORD') CONTAINSANY (%s)",
      "out('OF_RECORD') CONTAINSALL (%s)" })
  void aContainsConditionIsEvaluatedOncePerDistinctRecord(final String operator) {
    database.transaction(() -> {
      final Map<String, Object> params = issueParams();
      params.remove("terms");
      final ResultSet rs = database.query("sql", "SELECT external_id FROM Chunk WHERE " + operator.formatted(FILTER), params);
      final TreeSet<String> ids = new TreeSet<>();
      while (rs.hasNext())
        ids.add(rs.next().getProperty("external_id"));

      assertThat(ids).isEqualTo(expectedVisibleChunks());

      final FilterVerdictCache cache = verdictCache(rs);
      assertThat(cache).as("verdict cache in use").isNotNull();
      assertThat(cache.getMisses()).as("one evaluation per distinct record").isEqualTo(RECORDS);
      assertThat(cache.getHits()).isEqualTo(RECORDS * CHUNKS_PER_RECORD - RECORDS);
      assertThat(cache.size()).isEqualTo(RECORDS);
      rs.close();
    });
  }

  /** Two CONTAINS conditions over the same records: each keeps its own verdicts. */
  @Test
  void twoContainsConditionsOnTheSameRecordsKeepTheirOwnVerdicts() {
    database.transaction(() -> {
      final ResultSet rs = database.query("sql",
          "SELECT external_id FROM Chunk WHERE out('OF_RECORD') CONTAINS (partition = 'p0') AND NOT (out('OF_RECORD') CONTAINSANY (partition = 'p1'))");
      final TreeSet<String> ids = new TreeSet<>();
      while (rs.hasNext())
        ids.add(rs.next().getProperty("external_id"));
      assertThat(ids).isEqualTo(expectedVisibleChunks());

      final FilterVerdictCache cache = verdictCache(rs);
      assertThat(cache.getMisses()).as("one evaluation per distinct record and condition").isEqualTo(RECORDS + RECORDS / VISIBLE_EVERY);
      rs.close();
    });
  }

  /** A CONTAINS condition that compares the record with the row is answered per row and never remembered. */
  @ParameterizedTest
  @ValueSource(strings = { "out('OF_RECORD') CONTAINS (partition = $current.partition)",
      "out('OF_RECORD') CONTAINSANY (partition = $current.partition)",
      "out('OF_RECORD') CONTAINSALL (partition = $current.partition)" })
  void aContainsConditionReadingTheRowIsNotCached(final String where) {
    database.transaction(() -> {
      database.command("sql", "UPDATE Chunk SET partition = out('OF_RECORD')[0].partition WHERE external_id LIKE '%-C0'").close();
      database.command("sql", "UPDATE Chunk SET partition = 'p0' WHERE partition IS NULL AND out('OF_RECORD')[0].partition = 'p0'").close();

      final ResultSet rs = database.query("sql", "SELECT external_id FROM Chunk WHERE " + where);
      final TreeSet<String> ids = new TreeSet<>();
      while (rs.hasNext())
        ids.add(rs.next().getProperty("external_id"));

      final TreeSet<String> expected = expectedVisibleChunks();
      for (int r = 0; r < RECORDS; r++)
        expected.add(recordId(r) + "-C0");
      assertThat(ids).isEqualTo(expected);
      final FilterVerdictCache cache = verdictCache(rs);
      assertThat(cache == null || cache.size() == 0).as("nothing remembered for a row-dependent condition").isTrue();
      rs.close();
    });
  }

  /** A change committed while a CONTAINS query is being iterated is seen by the next row reaching the same record. */
  @ParameterizedTest
  @ValueSource(strings = { "out('OF_RECORD') CONTAINS (status = 'completed')", "out('OF_RECORD') CONTAINSANY (status = 'completed')", "out('OF_RECORD') CONTAINSALL (status = 'completed')" })
  void aChangeCommittedWhileIteratingAContainsConditionIsSeenByTheNextRow(final String where) {
    final ResultSet rs = database.query("sql", "SELECT external_id FROM Chunk WHERE " + where);
    assertThat(rs.hasNext()).isTrue();
    rs.next();
    assertThat(verdictCache(rs).size()).as("the first row's record is remembered").isEqualTo(1);

    database.transaction(() -> database.command("sql", "UPDATE Record SET status = 'archived'").close());

    int after = 0;
    while (rs.hasNext()) {
      rs.next();
      ++after;
    }
    assertThat(after).as("no row is answered with the verdict taken before the update").isZero();
    rs.close();
  }

  /**
   * Conditions nest - a {@code CONTAINS (...)} inside another, a filter inside a {@code CONTAINS} condition - and they all
   * share the one cache of the execution. When the database changes while the outer condition is being evaluated, the
   * nested lookup that follows the change revalidates the cache. The outer verdict then describes a mix of both states
   * and must not be remembered: the next row reaching the same record has to evaluate the condition again.
   */
  @Test
  void aVerdictTakenAcrossAChangeIsNotRememberedEvenAfterANestedLookupRevalidatedTheCache() {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final FilterVerdictCache verdicts = FilterVerdictCache.of(context);
    assertThat(verdicts).isNotNull();

    final Identifiable record = database.iterateType("Record", false).next();
    final RID rid = record.getIdentity();
    final BooleanExpression inner = new StubCondition((item, ctx) -> true);
    final BooleanExpression outer = new StubCondition((item, ctx) -> {
      database.transaction(() -> database.command("sql", "UPDATE " + rid + " SET status = 'archived'").close());
      return FilterVerdictCache.matches(inner, item, verdicts, ctx);
    });

    assertThat(FilterVerdictCache.matches(outer, record, verdicts, context)).isTrue();
    assertThat(verdicts.lookup(outer, rid)).as("the verdict taken across the change is not remembered").isNull();
    assertThat(verdicts.lookup(inner, rid)).as("the nested verdict, taken after the change, is").isTrue();
  }

  @Test
  void aVerdictTakenWithNoChangeIsRememberedAlongsideTheNestedOne() {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final FilterVerdictCache verdicts = FilterVerdictCache.of(context);

    final Identifiable record = database.iterateType("Record", false).next();
    final BooleanExpression inner = new StubCondition((item, ctx) -> true);
    final BooleanExpression outer = new StubCondition((item, ctx) -> !FilterVerdictCache.matches(inner, item, verdicts, ctx));

    assertThat(FilterVerdictCache.matches(outer, record, verdicts, context)).isFalse();
    assertThat(verdicts.lookup(outer, record.getIdentity())).isFalse();
    assertThat(verdicts.lookup(inner, record.getIdentity())).isTrue();
  }

  /** A condition whose verdict is computed by a callback, to drive the cache through a nested evaluation. */
  private static final class StubCondition extends BooleanExpression {
    private final BiPredicate<Identifiable, CommandContext> verdict;

    private StubCondition(final BiPredicate<Identifiable, CommandContext> verdict) {
      this.verdict = verdict;
    }

    @Override
    public Boolean evaluate(final Identifiable currentRecord, final CommandContext context) {
      return verdict.test(currentRecord, context);
    }

    @Override
    public Boolean evaluate(final Result currentRecord, final CommandContext context) {
      throw new UnsupportedOperationException();
    }

    @Override
    public BooleanExpression copy() {
      return this;
    }

    @Override
    public void extractSubQueries(final SubQueryCollector collector) {
    }

    @Override
    public List<String> getMatchPatternInvolvedAliases() {
      return null;
    }
  }

  @Test
  void staticCheckAcceptsTheConditionOfContains() {
    assertThat(isContainsConditionCacheable(FILTER)).isTrue();
    assertThat(isContainsConditionCacheable("partition = $current.partition")).as("reads the row").isFalse();
    assertThat(isContainsConditionCacheable("x = randomInt(10)")).as("a non-repeatable function").isFalse();
  }

  private boolean isContainsConditionCacheable(final String condition) {
    final Statement statement = ((DatabaseInternal) database).getStatementCache()
        .get("SELECT FROM Chunk WHERE out('OF_RECORD') CONTAINS (" + condition + ")");
    final ContainsCondition[] found = new ContainsCondition[1];
    SqlAstInspector.allNodesMatch(statement, (SimpleNode node) -> {
      if (found[0] == null && node instanceof ContainsCondition contains && contains.condition != null)
        found[0] = contains;
      return true;
    });
    assertThat(found[0]).as("the CONTAINS condition of " + condition).isNotNull();
    return FilterVerdictCache.isCacheable(found[0].condition);
  }

  private List<String> runIssueQuery() {
    final List<String> ids = new ArrayList<>();
    database.transaction(() -> {
      final ResultSet rs = database.query("sql", ISSUE_QUERY, issueParams());
      while (rs.hasNext())
        ids.add(rs.next().getProperty("external_id"));
      rs.close();
    });
    return ids;
  }

  private boolean isCacheable(final String condition) {
    final Statement statement = ((DatabaseInternal) database).getStatementCache()
        .get("SELECT FROM Chunk WHERE out('OF_RECORD')[" + condition + "].size() > 0");
    final OrBlock[] found = new OrBlock[1];
    SqlAstInspector.allNodesMatch(statement, (SimpleNode node) -> {
      if (found[0] == null && node instanceof Modifier modifier && modifier.condition != null)
        found[0] = modifier.condition;
      return true;
    });
    assertThat(found[0]).as("the filter condition of " + condition).isNotNull();
    return FilterVerdictCache.isCacheable(found[0]);
  }

  private static FilterVerdictCache verdictCache(final ResultSet rs) {
    for (final ExecutionStep step : rs.getExecutionPlan().get().getSteps())
      if (step instanceof AbstractExecutionStep abstractStep) {
        final Object cached = abstractStep.getContext().getCachedValue(FilterVerdictCache.CONTEXT_KEY);
        if (cached instanceof FilterVerdictCache cache)
          return cache;
      }
    return null;
  }
}
