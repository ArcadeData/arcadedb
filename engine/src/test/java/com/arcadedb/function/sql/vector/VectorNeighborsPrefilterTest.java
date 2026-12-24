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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.BaseRecord;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.PageManager;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.exception.CommandParameterMissingException;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.vector.LSMVectorIndex;
import com.arcadedb.query.sql.SQLQueryEngine;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for the vector SQL functions, one nested class per fixed issue.
 */
class VectorNeighborsPrefilterTest {
  /**
   * Issue #10169: restricting {@code vector.neighbors} by a property took a {@code filter} subquery listing every RID in scope,
   * which loads every record in scope and builds a set of them on every call. The {@code where} option tests the predicate on
   * each candidate the search meets instead, as an equality map or as a SQL condition, on {@code vector.neighbors} and
   * {@code vector.sparseNeighbors} alike.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class VectorNeighborsWherePredicate extends TestHelper {
    private static final int     RECORDS = 600;
    private static final float[] QUERY   = { 1.0f, 0.2f, 0.1f, 0.0f };

    private void seedDense() {
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE Passage BUCKETS 2");
        database.command("sql", "CREATE PROPERTY Passage.space STRING");
        database.command("sql", "CREATE PROPERTY Passage.year INTEGER");
        database.command("sql", "CREATE PROPERTY Passage.embedding ARRAY_OF_FLOATS");
        database.command("sql", "CREATE INDEX ON Passage (embedding) LSM_VECTOR METADATA { dimensions: 4, similarity: 'COSINE' }");
      });
      final Random random = new Random(10169);
      database.transaction(() -> {
        for (int i = 0; i < RECORDS; i++)
          database.newDocument("Passage")
              .set("space", i % 3 == 0 ? "a" : "b")
              .set("year", 2000 + i % 25)
              .set("embedding", new float[] { random.nextFloat(), random.nextFloat(), random.nextFloat(), random.nextFloat() })
              .save();
      });
    }

    private List<Result> query(final String sql, final Object... args) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", sql, args)) {
        rs.forEachRemaining(rows::add);
      }
      return rows;
    }

    private List<Result> query(final String sql, final Map<String, Object> params) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", sql, params)) {
        rs.forEachRemaining(rows::add);
      }
      return rows;
    }

    private static List<RID> rids(final List<Result> rows) {
      final List<RID> out = new ArrayList<>(rows.size());
      for (final Result r : rows)
        out.add(r.getProperty("@rid"));
      return out;
    }

    private long readRecords() {
      return ((Number) database.getStats().get("readRecord")).longValue();
    }

    @Test
    void anEqualityMapAnswersWhatTheFilterSubqueryAnswers() {
      seedDense();

      final long beforeFilter = readRecords();
      final List<Result> byFilter = query("""
          SELECT expand(`vector.neighbors`('Passage[embedding]', ?, 10,
            { filter: (SELECT @rid FROM Passage WHERE space = 'a').@rid }))""", QUERY);
      final long filterLoads = readRecords() - beforeFilter;

      final long beforeWhere = readRecords();
      final List<Result> byWhere = query("""
          SELECT expand(`vector.neighbors`('Passage[embedding]', :q, 10, { where: { space: :space } }))""",
          Map.of("q", QUERY, "space", "a"));
      final long whereLoads = readRecords() - beforeWhere;

      assertThat(byWhere).hasSize(10);
      for (final Result r : byWhere)
        assertThat(r.<String>getProperty("space")).isEqualTo("a");
      assertThat(rids(byWhere)).containsExactlyElementsOf(rids(byFilter));
      // The filter loads every record in scope (200 of them) to list their RIDs; the predicate only the candidates the search met
      assertThat(whereLoads).isLessThan(filterLoads);
    }

    @Test
    void aSqlConditionWithAParameterRestrictsTheCandidates() {
      seedDense();

      final List<Result> rows = query("""
          SELECT expand(`vector.neighbors`('Passage[embedding]', :q, 8, { where: 'space = :space AND year >= :minYear' }))""",
          Map.of("q", QUERY, "space", "b", "minYear", 2020));

      assertThat(rows).hasSize(8);
      for (final Result r : rows) {
        assertThat(r.<String>getProperty("space")).isEqualTo("b");
        assertThat(r.<Integer>getProperty("year")).isGreaterThanOrEqualTo(2020);
      }
      final List<Result> reference = query("""
          SELECT expand(`vector.neighbors`('Passage[embedding]', ?, 8,
            { filter: (SELECT @rid FROM Passage WHERE space = 'b' AND year >= 2020).@rid }))""", QUERY);
      assertThat(rids(rows)).containsExactlyElementsOf(rids(reference));
    }

    @Test
    void whereAndFilterTogetherKeepOnlyTheCandidatesBothAccept() {
      seedDense();
      final List<RID> scope = new ArrayList<>();
      for (final Result r : query("SELECT @rid AS rid FROM Passage WHERE year < 2005"))
        scope.add(r.getProperty("rid"));

      final List<Result> rows = query("""
          SELECT expand(`vector.neighbors`('Passage[embedding]', :q, 5, { filter: :scope, where: { space: 'a' } }))""",
          Map.of("q", QUERY, "scope", scope));

      assertThat(rows).hasSize(5);
      for (final Result r : rows) {
        assertThat(r.<String>getProperty("space")).isEqualTo("a");
        assertThat(r.<Integer>getProperty("year")).isLessThan(2005);
      }
    }

    @Test
    void aPredicateNoRecordSatisfiesAnswersNothing() {
      seedDense();

      assertThat(query("""
          SELECT expand(`vector.neighbors`('Passage[embedding]', ?, 5, { where: { space: 'none' } }))""", QUERY)).isEmpty();
    }

    @Test
    void aWhereThatIsNeitherAMapNorAConditionIsRefused() {
      seedDense();

      assertThatThrownBy(() -> query("SELECT expand(`vector.neighbors`('Passage[embedding]', ?, 5, { where: 3 }))", QUERY))
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("'where'");
      assertThatThrownBy(() -> query("SELECT expand(`vector.neighbors`('Passage[embedding]', ?, 5, { where: {} }))", QUERY))
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("'where'");
    }

    @Test
    void aPositionalParameterInAConditionIsRefused() {
      seedDense();

      // the `?` of the condition would be read as the query's first positional value, the query vector
      assertThatThrownBy(() -> query("SELECT expand(`vector.neighbors`('Passage[embedding]', ?, 5, { where: 'space = ?' }))", QUERY,
          "a")).isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("positional");
      assertThat(RecordPredicateRidSet.hasPositionalParameter("space = '?' AND `a?b` = \"x?\"")).isFalse();
      assertThat(RecordPredicateRidSet.hasPositionalParameter("space = 'it\\'s' AND year = ?")).isTrue();
      assertThat(RecordPredicateRidSet.hasPositionalParameter("title = 'it\\'s ?'")).isFalse();
    }

    @Test
    void sparseNeighborsTakesTheSameWhere() {
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE Sparse BUCKETS 2");
        database.command("sql", "CREATE PROPERTY Sparse.space STRING");
        database.command("sql", "CREATE PROPERTY Sparse.tokens ARRAY_OF_INTEGERS");
        database.command("sql", "CREATE PROPERTY Sparse.weights ARRAY_OF_FLOATS");
        database.command("sql", "CREATE INDEX ON Sparse (tokens, weights) LSM_SPARSE_VECTOR METADATA { dimensions: 16 }");
      });
      final Random random = new Random(10169);
      database.transaction(() -> {
        for (int i = 0; i < 200; i++)
          database.newDocument("Sparse")
              .set("space", i % 2 == 0 ? "a" : "b")
              .set("tokens", new int[] { 0, 1 + random.nextInt(15) })
              .set("weights", new float[] { random.nextFloat(), random.nextFloat() })
              .save();
      });

      final List<Result> byWhere = query("""
          SELECT expand(`vector.sparseNeighbors`('Sparse[tokens,weights]', [0], [1.0], 6, { where: "space = 'b'" }))""");
      final List<Result> byFilter = query("""
          SELECT expand(`vector.sparseNeighbors`('Sparse[tokens,weights]', [0], [1.0], 6,
            { filter: (SELECT @rid FROM Sparse WHERE space = 'b').@rid }))""");

      assertThat(byWhere).hasSize(6);
      for (final Result r : byWhere)
        assertThat(r.<String>getProperty("space")).isEqualTo("b");
      assertThat(rids(byWhere)).containsExactlyElementsOf(rids(byFilter));
    }
  }

  /**
   * Issue #12112: a subquery in the {@code where} condition of {@code vector.neighbors} / {@code vector.sparseNeighbors} ran again
   * for every candidate the search tested, so a membership test such as {@code external_id IN (SELECT ...)} cost the subquery
   * times the candidates, 20x to 35x the equivalent {@code filter}. An uncorrelated subquery now runs once per call, as the
   * {@code WHERE} of a {@code SELECT} lifts it into a LET evaluated once.
   * <p>
   * The subqueries project every row through a counting function, so the count is the number of rows the subquery produced
   * over the whole call: one execution of a two-row subquery counts 2, one per candidate counts 2 per candidate tested.
   */
  @Nested
  class WhereSubqueryRunsOncePerCall extends TestHelper {
    private static final String        COUNTED = "issue12112Counted";
    private static final int           RECORDS = 600;
    private static final float[]       QUERY   = { 1.0f, 0.2f, 0.1f, 0.0f };
    private final        AtomicInteger calls   = new AtomicInteger();

    @Override
    protected void beginTest() {
      functions().register(new SQLFunctionAbstract(COUNTED) {
        @Override
        public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
            final CommandContext context) {
          calls.incrementAndGet();
          return params[0];
        }

        @Override
        public String getSyntax() {
          return COUNTED + "(<value>)";
        }
      });

      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE Passage BUCKETS 2");
        database.command("sql", "CREATE PROPERTY Passage.space STRING");
        database.command("sql", "CREATE PROPERTY Passage.year INTEGER");
        database.command("sql", "CREATE PROPERTY Passage.embedding ARRAY_OF_FLOATS");
        database.command("sql", "CREATE INDEX ON Passage (embedding) LSM_VECTOR METADATA { dimensions: 4, similarity: 'COSINE' }");
        database.command("sql", "CREATE DOCUMENT TYPE Allowed");
        database.command("sql", "CREATE PROPERTY Allowed.name STRING");
      });
      final Random random = new Random(12112);
      database.transaction(() -> {
        for (int i = 0; i < RECORDS; i++)
          database.newDocument("Passage")
              .set("space", switch (i % 3) {
                case 0 -> "a";
                case 1 -> "b";
                default -> "c";
              })
              .set("year", 2000 + i % 25)
              .set("embedding", new float[] { random.nextFloat(), random.nextFloat(), random.nextFloat(), random.nextFloat() })
              .save();
        database.newDocument("Allowed").set("name", "a").save();
        database.newDocument("Allowed").set("name", "c").save();
      });
    }

    @Override
    protected void endTest() {
      functions().unregister(COUNTED);
    }

    private DefaultSQLFunctionFactory functions() {
      return ((SQLQueryEngine) database.getQueryEngine("sql")).getFunctionFactory();
    }

    private List<Result> query(final String sql, final Map<String, Object> params) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", sql, params)) {
        rs.forEachRemaining(rows::add);
      }
      return rows;
    }

    private static List<RID> rids(final List<Result> rows) {
      final List<RID> out = new ArrayList<>(rows.size());
      for (final Result r : rows)
        out.add(r.getProperty("@rid"));
      return out;
    }

    @Test
    void anUncorrelatedSubqueryRunsOncePerCallAndAnswersWhatTheFilterAnswers() {
      final Map<String, Object> params = Map.of("q", QUERY, "minYear", 2005);
      final List<Result> byFilter = query("""
          SELECT expand(`vector.neighbors`('Passage[embedding]', :q, 10,
            { filter: (SELECT @rid FROM Passage WHERE space IN (SELECT issue12112Counted(name) AS name FROM Allowed)
                       AND year >= :minYear).@rid }))""", params);

      calls.set(0);
      final List<Result> byWhere = query("""
          SELECT expand(`vector.neighbors`('Passage[embedding]', :q, 10,
            { where: 'space IN (SELECT issue12112Counted(name) AS name FROM Allowed) AND year >= :minYear' }))""", params);

      assertThat(byWhere).hasSize(10);
      for (final Result r : byWhere) {
        assertThat(r.<String>getProperty("space")).isIn("a", "c");
        assertThat(r.<Integer>getProperty("year")).isGreaterThanOrEqualTo(2005);
      }
      assertThat(rids(byWhere)).containsExactlyElementsOf(rids(byFilter));
      assertThat(calls.get()).as("the two-row subquery ran once for the call, not once per candidate").isEqualTo(2);
    }

    @Test
    void sparseNeighborsRunsTheSubqueryOncePerCallToo() {
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE Sparse BUCKETS 2");
        database.command("sql", "CREATE PROPERTY Sparse.space STRING");
        database.command("sql", "CREATE PROPERTY Sparse.tokens ARRAY_OF_INTEGERS");
        database.command("sql", "CREATE PROPERTY Sparse.weights ARRAY_OF_FLOATS");
        database.command("sql", "CREATE INDEX ON Sparse (tokens, weights) LSM_SPARSE_VECTOR METADATA { dimensions: 16 }");
      });
      final Random random = new Random(12112);
      database.transaction(() -> {
        for (int i = 0; i < 200; i++)
          database.newDocument("Sparse")
              .set("space", i % 2 == 0 ? "a" : "b")
              .set("tokens", new int[] { 0, 1 + random.nextInt(15) })
              .set("weights", new float[] { random.nextFloat(), random.nextFloat() })
              .save();
      });

      final List<Result> byFilter = query("""
          SELECT expand(`vector.sparseNeighbors`('Sparse[tokens,weights]', [0], [1.0], 6,
            { filter: (SELECT @rid FROM Sparse WHERE space IN (SELECT name FROM Allowed)).@rid }))""", Map.of());

      calls.set(0);
      final List<Result> byWhere = query("""
          SELECT expand(`vector.sparseNeighbors`('Sparse[tokens,weights]', [0], [1.0], 6,
            { where: 'space IN (SELECT issue12112Counted(name) AS name FROM Allowed)' }))""", Map.of());

      assertThat(byWhere).hasSize(6);
      for (final Result r : byWhere)
        assertThat(r.<String>getProperty("space")).isEqualTo("a");
      assertThat(rids(byWhere)).containsExactlyElementsOf(rids(byFilter));
      assertThat(calls.get()).as("the two-row subquery ran once for the call, not once per candidate").isEqualTo(2);
    }

    /**
     * Issue #13179: a subquery compared with {@code =} (or any operator but {@code IN}) was not lifted, so the {@code where}
     * condition still ran it once per candidate.
     */
    @Test
    void aSubqueryComparedWithEqualsRunsOncePerCallToo() {
      final Map<String, Object> params = Map.of("q", QUERY);
      final List<Result> byFilter = query("""
          SELECT expand(`vector.neighbors`('Passage[embedding]', :q, 10,
            { filter: (SELECT @rid FROM Passage WHERE space = 'a').@rid }))""", params);

      calls.set(0);
      final List<Result> byWhere = query("""
          SELECT expand(`vector.neighbors`('Passage[embedding]', :q, 10,
            { where: 'space = (SELECT issue12112Counted(name) AS name FROM Allowed WHERE name = "a").name[0]' }))""", params);

      assertThat(byWhere).hasSize(10);
      for (final Result r : byWhere)
        assertThat(r.<String>getProperty("space")).isEqualTo("a");
      assertThat(rids(byWhere)).containsExactlyElementsOf(rids(byFilter));
      assertThat(calls.get()).as("the one-row subquery ran once for the call, not once per candidate").isEqualTo(1);
    }

    @Test
    void eachCallReadsItsOwnSubqueryNotTheEnclosingStatementsOne() {
      // The enclosing SELECT lifts its own subquery under the same generated alias the condition's subquery gets: each must
      // read its own value, and each condition's subquery runs once per call (two outer rows, one row per subquery)
      calls.set(0);
      final List<Result> rows = query("""
          SELECT name,
                 `vector.neighbors`('Passage[embedding]', :q, 5, { where: "space IN (SELECT issue12112Counted(name) AS name FROM Allowed WHERE name = 'a')" }) AS a,
                 `vector.neighbors`('Passage[embedding]', :q, 5, { where: "space IN (SELECT issue12112Counted(name) AS name FROM Allowed WHERE name = 'c')" }) AS c
          FROM Allowed WHERE name IN (SELECT name FROM Allowed) ORDER BY name""", Map.of("q", QUERY));

      assertThat(rows).hasSize(2);
      for (final Result row : rows) {
        assertThat(spaces(row.getProperty("a"))).containsOnly("a").hasSize(5);
        assertThat(spaces(row.getProperty("c"))).containsOnly("c").hasSize(5);
      }
      assertThat(calls.get()).as("two outer rows, two calls each, one one-row subquery per call").isEqualTo(4);
    }

    @Test
    void aSubqueryReturningNothingAcceptsNoCandidate() {
      assertThat(query("""
          SELECT expand(`vector.neighbors`('Passage[embedding]', :q, 5,
            { where: "space IN (SELECT issue12112Counted(name) AS name FROM Allowed WHERE name = 'none')" }))""",
          Map.of("q", QUERY))).isEmpty();
    }

    @Test
    void aSubqueryThatRefersToItsParentStillFollowsTheEnclosingRow() {
      final List<Result> rows = query("""
          SELECT name,
                 `vector.neighbors`('Passage[embedding]', :q, 5, { where: "space IN (SELECT name FROM Allowed WHERE name = $parent.$current.name)" }) AS n
          FROM Allowed ORDER BY name""", Map.of("q", QUERY));

      assertThat(rows).hasSize(2);
      for (final Result row : rows)
        assertThat(spaces(row.getProperty("n"))).containsOnly(row.<String>getProperty("name")).hasSize(5);
    }

    @Test
    void aSubqueryThatRefersToItsParentRunsOncePerCallToo() {
      // The candidate is never bound to a variable the subquery can see, so within one call a $parent subquery reads only the
      // enclosing row, which the call does not change: re-running it before each test answered the same rows every time
      calls.set(0);
      final List<Result> rows = query("""
          SELECT name,
                 `vector.neighbors`('Passage[embedding]', :q, 5,
                   { where: "space IN (SELECT issue12112Counted(name) AS name FROM Allowed WHERE name = $parent.$current.name)" }) AS n
          FROM Allowed ORDER BY name""", Map.of("q", QUERY));

      assertThat(rows).hasSize(2);
      for (final Result row : rows)
        assertThat(spaces(row.getProperty("n"))).containsOnly(row.<String>getProperty("name")).hasSize(5);
      assertThat(calls.get()).as("two outer rows, one call each, one one-row subquery per call").isEqualTo(2);
    }

    private List<String> spaces(final Object neighbors) {
      final List<String> out = new ArrayList<>();
      for (final Object neighbor : (List<?>) neighbors) {
        final Object record = neighbor instanceof Result r ? r.getProperty("record") : ((Map<?, ?>) neighbor).get("record");
        out.add(((Document) (record instanceof Result r ? r.getElement().orElseThrow() : record)).getString("space"));
      }
      return out;
    }
  }

  /**
   * Issue #10921: the {@code where} option of {@code vector.neighbors} and {@code db.index.vector.queryNodes} never took the
   * pre-filter plan of issue #6502, because a predicate has no size to compare with the selectivity threshold. A selective
   * predicate therefore walked most of the graph, a record loaded per candidate, until it had met {@code k} members: 20 matches
   * of 100,000 cost about 220 ms against 1 ms for a broad predicate, with or without an index on the property.
   * <p>
   * A predicate whose equalities bind an index of the searched bucket now lists its candidates through it, and when they are
   * under the threshold the search scores them directly. The index answers the whole predicate exactly when it binds every
   * equality and the predicate holds nothing else: no record is loaded then. Otherwise the candidates are scored, then tested
   * nearest first.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class WhereIndexedPrefilterPlan extends TestHelper {
    private static final int     RECORDS = 2_000;
    // one record in 100 has tenant 1: 20 of 2,000, far under the 20% threshold
    private static final int     EVERY   = 100;
    private static final int     K       = 5;
    private static final float[] QUERY   = { 0.9f, 0.1f, 0.3f, 0.5f };

    private void seed() {
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE Doc BUCKETS 2");
        database.command("sql", "CREATE PROPERTY Doc.tenant INTEGER");
        database.command("sql", "CREATE PROPERTY Doc.color STRING");
        database.command("sql", "CREATE PROPERTY Doc.name STRING");
        database.command("sql", "CREATE PROPERTY Doc.day DATE");
        database.command("sql", "CREATE PROPERTY Doc.weight DOUBLE");
        database.command("sql", "CREATE PROPERTY Doc.serial LONG");
        database.command("sql", "CREATE PROPERTY Doc.embedding ARRAY_OF_FLOATS");
      });
      final Random random = new Random(10921);
      database.transaction(() -> {
        for (int i = 0; i < RECORDS; i++)
          database.newDocument("Doc")
              .set("tenant", i % EVERY == 0 ? 1 : 0)
              .set("color", i % 3 == 0 ? "red" : "blue")
              .set("name", i % 4 == 0 ? "Alpha" : "alpha")
              .set("day", i % EVERY == 0 ? LocalDate.of(2024, 1, 2) : LocalDate.of(2024, 1, 1))
              .set("weight", i % EVERY == 0 ? 1.0d : 0.5d)
              .set("serial", i % EVERY == 0 ? 7_000_000_000L : 1L)
              .set("embedding", new float[] { random.nextFloat(), random.nextFloat(), random.nextFloat(), random.nextFloat() })
              .save();
      });
      // Created over the loaded rows, so the graph is built and the search does not answer from the delta buffer alone
      database.command("sql", "CREATE INDEX ON Doc (tenant) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON Doc (name COLLATE CI) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON Doc (day) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON Doc (weight) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON Doc (serial) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA { dimensions: 4, similarity: 'EUCLIDEAN' }");
    }

    @Test
    void anIndexedEqualityMapTakesThePreFilterPlan() {
      seed();

      final long plansBefore = preFilterSearches();
      final long readsBefore = readRecords();
      final List<Result> rows = neighbors("{ where: { tenant: :tenant } }", Map.of("tenant", 1));
      final long reads = readRecords() - readsBefore;

      assertThat(preFilterSearches() - plansBefore).as("every bucket takes the pre-filter plan").isEqualTo(2);
      assertThat(rids(rows)).containsExactlyElementsOf(rids(byFilter("tenant = 1")));

      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, 0f);
      try {
        final long walkReadsBefore = readRecords();
        assertThat(rids(neighbors("{ where: { tenant: :tenant } }", Map.of("tenant", 1)))).containsExactlyElementsOf(rids(rows));
        final long walkReads = readRecords() - walkReadsBefore;
        // The walk reads most of the records, since the predicate keeps 1 in 100; the plan gives the walk up after a few dozen
        // candidates and scores the 10 the index lists in each bucket
        assertThat(walkReads).as("the walk the plan replaces").isGreaterThan(RECORDS / 2);
        assertThat(reads * 3).isLessThan(walkReads);
      } finally {
        database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY,
            GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY.getDefValue());
      }
    }

    @Test
    void anIndexedSqlEqualityTakesThePreFilterPlan() {
      seed();

      final long plansBefore = preFilterSearches();
      final List<Result> rows = neighbors("{ where: 'tenant = :tenant' }", Map.of("tenant", 1));

      assertThat(preFilterSearches() - plansBefore).isEqualTo(2);
      assertThat(rids(rows)).containsExactlyElementsOf(rids(byFilter("tenant = 1")));
    }

    @Test
    void anIndexedEqualityWithAnotherConditionScoresTheIndexedCandidatesThenTestsThem() {
      seed();

      final long plansBefore = preFilterSearches();
      final long readsBefore = readRecords();
      final List<Result> rows = neighbors("{ where: 'tenant = :tenant AND color = :color' }", Map.of("tenant", 1, "color", "red"));
      final long reads = readRecords() - readsBefore;

      assertThat(preFilterSearches() - plansBefore).isEqualTo(2);
      assertThat(rows).hasSize(K);
      assertThat(rids(rows)).containsExactlyElementsOf(rids(byFilter("tenant = 1 AND color = 'red'")));
      // The walk that the plan replaces reads most of the records, as the predicate keeps 7 in 2,000
      assertThat(reads).isLessThan(RECORDS / 3);

      // the same predicate as a map, with the key no index binds
      assertThat(rids(neighbors("{ where: { tenant: 1, color: 'red' } }", Map.of()))).containsExactlyElementsOf(rids(rows));
    }

    @Test
    void aBroadPredicateStaysOnTheGraphWalk() {
      seed();

      final long plansBefore = preFilterSearches();
      final List<Result> rows = neighbors("{ where: { tenant: 0 } }", Map.of());

      assertThat(preFilterSearches()).as("99% of the records are no pre-filter").isEqualTo(plansBefore);
      assertThat(rows).hasSize(K);
      for (final Result row : rows)
        assertThat(row.<Integer>getProperty("tenant")).isEqualTo(0);
    }

    @Test
    void aPredicateNoRecordSatisfiesAnswersNothing() {
      seed();

      final long plansBefore = preFilterSearches();
      assertThat(neighbors("{ where: { tenant: 7 } }", Map.of())).isEmpty();
      assertThat(preFilterSearches() - plansBefore).isEqualTo(2);
    }

    @Test
    void aCaseInsensitiveIndexListsCandidatesThatAreStillTested() {
      seed();

      final long plansBefore = preFilterSearches();
      // The CI index lists every spelling of the name, all 1,000 records of each bucket, and the equality keeps the 'Alpha' ones
      // only: the threshold is raised so the listing qualifies
      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, 1f);
      try {
        final List<Result> rows = neighbors("{ where: { name: 'Alpha' } }", Map.of());
        assertThat(preFilterSearches() - plansBefore).isEqualTo(2);
        assertThat(rows).hasSize(K);
        for (final Result row : rows)
          assertThat(row.<String>getProperty("name")).isEqualTo("Alpha");
        assertThat(rids(rows)).containsExactlyElementsOf(rids(byFilter("name = 'Alpha'")));
      } finally {
        database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY,
            GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY.getDefValue());
      }
    }

    @Test
    void theListingReadsTheTransactionsOwnWrites() {
      seed();

      database.transaction(() -> {
        // The nearest record of tenant 0 joins tenant 1, the nearest of tenant 1 leaves it
        final RID joining = rids(neighbors("{ where: { tenant: 0 } }", Map.of())).getFirst();
        final RID leaving = rids(neighbors("{ where: { tenant: 1 } }", Map.of())).getFirst();
        final MutableDocument joined = joining.asDocument().modify();
        joined.set("tenant", 1).save();
        final MutableDocument left = leaving.asDocument().modify();
        left.set("tenant", 0).save();

        final List<RID> rows = rids(neighbors("{ where: { tenant: 1 } }", Map.of()));
        assertThat(rows).contains(joining).doesNotContain(leaving);
        assertThat(rows).containsExactlyElementsOf(rids(byFilter("tenant = 1")));
      }, false);
    }

    @Test
    void aShortFilterWithAnUnindexedPredicateIsScoredThenTested() {
      seed();

      final List<RID> scope = new ArrayList<>();
      for (final Result r : query("SELECT @rid FROM Doc LIMIT 60", Map.of()))
        scope.add(r.getProperty("@rid"));

      final long plansBefore = preFilterSearches();
      final List<Result> rows = neighbors("{ filter: :scope, where: { color: 'red' } }", Map.of("scope", scope));

      assertThat(preFilterSearches() - plansBefore).isEqualTo(2);
      final Set<RID> inScope = new HashSet<>(scope);
      for (final Result row : rows) {
        assertThat(inScope).contains(row.<RID>getProperty("@rid"));
        assertThat(row.<String>getProperty("color")).isEqualTo("red");
      }
      final List<RID> redInScope = new ArrayList<>();
      for (final Result r : query("SELECT @rid FROM Doc WHERE @rid IN :scope AND color = 'red'", Map.of("scope", scope)))
        redInScope.add(r.getProperty("@rid"));
      assertThat(rids(rows)).containsExactlyElementsOf(rids(neighbors("{ filter: :scope }", Map.of("scope", redInScope))));
    }

    @Test
    void theGroupedSearchTakesThePlanToo() {
      seed();

      final long plansBefore = preFilterSearches();
      final List<Result> rows = neighbors("{ where: 'tenant = 1', groupBy: 'color', groupSize: 1 }", Map.of());

      assertThat(preFilterSearches() - plansBefore).isEqualTo(2);
      assertThat(rows).hasSize(2);
      final Set<String> colors = new HashSet<>();
      for (final Result row : rows) {
        assertThat(row.<Integer>getProperty("tenant")).isEqualTo(1);
        colors.add(row.getProperty("color"));
      }
      assertThat(colors).containsExactlyInAnyOrder("red", "blue");
    }

    @Test
    void theCypherWhereOptionTakesThePlan() {
      seed();

      final long plansBefore = preFilterSearches();
      final List<RID> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher",
          "CALL db.index.vector.queryNodes('Doc[embedding]', $k, $q, {where: {tenant: $tenant}}) YIELD node RETURN node",
          Map.of("k", K, "q", QUERY, "tenant", 1L))) {
        rs.forEachRemaining(r -> rows.add(r.<Document>getProperty("node").getIdentity()));
      }

      assertThat(preFilterSearches() - plansBefore).isEqualTo(2);
      assertThat(rows).containsExactlyElementsOf(rids(byFilter("tenant = 1")));
    }

    @Test
    void aValueTheKeyTypeReadsDifferentlyIsTestedNotLookedUp() {
      seed();

      // 1.5 is no INTEGER: the lookup would read it as 1 and answer every tenant 1 record, the equality accepts none
      assertThat(neighbors("{ where: { tenant: 1.5 } }", Map.of())).isEmpty();
      // '1' is SQL-equal to 1: the same rows as the number
      assertThat(rids(neighbors("{ where: { tenant: '1' } }", Map.of()))).containsExactlyElementsOf(rids(byFilter("tenant = 1")));
    }

    /**
     * The index lists the candidates of a value only when SQL {@code =} holds the key it reads equal to the value, and skips the
     * test only when that key is all the predicate asks: whatever the kind of the value, the answer is the one the predicate gives
     * tested on every record, which is what the plan answers when it is disabled. Every member is asked for, so both answers are
     * exact.
     */
    @Test
    void everyValueKindAnswersWhatThePredicateTestedOnEachRecordAnswers() {
      seed();

      final Object[][] cases = {
          { "tenant", 1 }, { "tenant", 1L }, { "tenant", 1.0d }, { "tenant", 1.5d }, { "tenant", "1" }, { "tenant", "x" },
          { "tenant", true }, { "day", LocalDate.of(2024, 1, 2) }, { "day", "2024-01-02" }, { "day", LocalDateTime.of(2024, 1, 2, 0, 0) },
          { "day", LocalDateTime.of(2024, 1, 2, 10, 30) }, { "day", 20240102 },
          { "weight", 1 }, { "weight", 1L }, { "weight", 1.0f }, { "weight", "1" }, { "weight", "1.0" }, { "weight", 0.9999999d },
          { "serial", 7_000_000_000L }, { "serial", 7_000_000_000d }, { "serial", "7000000000" }, { "serial", 7.0e9f },
          { "serial", (int) 7_000_000_000L } };
      for (final Object[] c : cases) {
        final String options = "{ where: { " + c[0] + ": :value } }";
        final Map<String, Object> params = Map.of("value", c[1]);
        final Set<RID> planned = new HashSet<>(rids(neighbors(options, params, RECORDS / EVERY)));

        database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, 0f);
        try {
          final Set<RID> tested = new HashSet<>(rids(neighbors(options, params, RECORDS / EVERY)));
          assertThat(planned).as("%s = %s (%s)", c[0], c[1], c[1].getClass().getSimpleName()).isEqualTo(tested);
        } finally {
          database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY,
              GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY.getDefValue());
        }
      }

      // A null is no key: `= null` matches no record, whether written in the condition or bound to a parameter
      final Map<String, Object> nullValue = new HashMap<>();
      nullValue.put("value", null);
      assertThat(neighbors("{ where: 'tenant = null' }", Map.of(), RECORDS / EVERY)).isEmpty();
      assertThat(neighbors("{ where: 'tenant = :value' }", nullValue, RECORDS / EVERY)).isEmpty();
    }

    private List<Result> neighbors(final String options, final Map<String, Object> params) {
      return neighbors(options, params, K);
    }

    private List<Result> neighbors(final String options, final Map<String, Object> params, final int k) {
      final Map<String, Object> all = new HashMap<>(params);
      all.put("q", QUERY);
      return query("SELECT expand(`vector.neighbors`('Doc[embedding]', :q, " + k + ", " + options + "))", all);
    }

    /** The reference answer: the same search restricted by the RIDs the condition selects, the pre-filter plan of a list. */
    private List<Result> byFilter(final String condition) {
      final List<RID> scope = new ArrayList<>();
      for (final Result r : query("SELECT @rid FROM Doc WHERE " + condition, Map.of()))
        scope.add(r.getProperty("@rid"));
      return neighbors("{ filter: :scope }", Map.of("scope", scope));
    }

    private List<Result> query(final String sql, final Map<String, Object> params) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", sql, params)) {
        rs.forEachRemaining(rows::add);
      }
      return rows;
    }

    private static List<RID> rids(final List<Result> rows) {
      final List<RID> out = new ArrayList<>(rows.size());
      for (final Result r : rows)
        out.add(r.getProperty("@rid"));
      return out;
    }

    private long readRecords() {
      return ((Number) database.getStats().get("readRecord")).longValue();
    }

    private long preFilterSearches() {
      long total = 0;
      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Doc[embedding]");
      for (final IndexInternal bucketIndex : index.getIndexesOnBuckets())
        total += ((Number) bucketIndex.getStats().getOrDefault("preFilterSearches", 0L)).longValue();
      return total;
    }
  }

  /**
   * Issue #12578: the where option listed its candidates through an index for {@code tenant = :t} and not for
   * {@code tenant IN :tenants}, the same lookup repeated, so a search scoped to a set of tenants walked the graph and loaded a
   * record per candidate: 68 ms against 4 ms on 150 tenants of 400 relationships.
   * <p>
   * One {@code IN} of constants is now looked up once per value and the listings are merged, under the same bound as one
   * equality.
   */
  @Nested
  class WhereInListing extends TestHelper {
    private static final int     RECORDS = 2_000;
    // 50 tenants of 40 records: two of them are 4% of the records and five are 10%, under the 20% threshold; fifteen are not
    private static final int     TENANTS = 50;
    private static final float[] QUERY   = { 0.9f, 0.1f, 0.3f, 0.5f };

    private void seed() {
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE Doc BUCKETS 2");
        database.command("sql", "CREATE PROPERTY Doc.tenant INTEGER");
        database.command("sql", "CREATE PROPERTY Doc.color STRING");
        database.command("sql", "CREATE PROPERTY Doc.weight DOUBLE");
        database.command("sql", "CREATE PROPERTY Doc.serial LONG");
        database.command("sql", "CREATE PROPERTY Doc.day DATE");
        database.command("sql", "CREATE PROPERTY Doc.embedding ARRAY_OF_FLOATS");
      });
      final Random random = new Random(12578);
      database.transaction(() -> {
        for (int i = 0; i < RECORDS; i++)
          database.newDocument("Doc")
              .set("tenant", i % TENANTS)
              .set("color", i % 2 == 0 ? "red" : "blue")
              .set("weight", (double) (i % TENANTS))
              .set("serial", (i % TENANTS) * 10_000_000_000L)
              .set("day", LocalDate.of(2024, 1, 1).plusDays(i % TENANTS))
              .set("embedding", new float[] { random.nextFloat(), random.nextFloat(), random.nextFloat(), random.nextFloat() })
              .save();
      });
      database.command("sql", "CREATE INDEX ON Doc (tenant) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON Doc (weight) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON Doc (serial) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON Doc (day) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA { dimensions: 4, similarity: 'EUCLIDEAN' }");
    }

    @Test
    void aSetOfTenantsIsAnsweredFromTheIndexLikeOneTenant() {
      seed();

      for (final List<Integer> tenants : List.of(List.of(3), List.of(3, 7), List.of(3, 7, 11, 19, 23))) {
        final long plansBefore = preFilterSearches();
        final List<Result> rows = neighbors("{ where: 'tenant IN :tenants' }", Map.of("tenants", tenants), 400);

        // Whether each bucket takes the plan is the walk's call, from its own estimate of the predicate's selectivity: two
        // tenants take it in both, five in at least one. The answer is the same either way
        assertThat(preFilterSearches() - plansBefore).as("%s takes the pre-filter plan", tenants)
            .isGreaterThanOrEqualTo(tenants.size() <= 2 ? 2 : 1);
        assertThat(rids(rows)).as("%s", tenants).hasSize(tenants.size() * RECORDS / TENANTS)
            .containsExactlyInAnyOrderElementsOf(reference(tenants));
      }
    }

    /**
     * The listing must answer what the test on each record answers, for every kind of value an {@code IN} can hold, as a list
     * and as a set: the same search with the plan on and with it off ({@code PREFILTER_MAX_SELECTIVITY} 0, every candidate
     * tested). A set is read by the test as a hash probe that converts nothing, a list as {@code =} reads each item, so the two
     * can answer differently for one value, and the listing has to follow whichever the test follows.
     */
    @Test
    void everyKindOfValueInAListOrASetAnswersWhatThePredicateTestedOnEachRecordAnswers() {
      seed();

      final Object[][] cases = {
          { "tenant", List.of(3) }, { "tenant", List.of(3L) }, { "tenant", List.of(3.0d) }, { "tenant", List.of("3") },
          { "tenant", List.of(3, "x") }, { "tenant", List.of("x") }, { "tenant", List.of(true) }, { "tenant", List.of(3.5d) },
          { "tenant", List.of(3, "7") }, { "tenant", List.of("3", "7") }, { "tenant", List.of(3L, 7.0d) },
          { "weight", List.of(3) }, { "weight", List.of(3L) }, { "weight", List.of(3.0f) }, { "weight", List.of("3") },
          { "weight", List.of("3.0") }, { "weight", List.of(2.9999999d) }, { "weight", List.of(3, "7.0") },
          { "serial", List.of(30_000_000_000L) }, { "serial", List.of(3.0e10d) }, { "serial", List.of("30000000000") },
          { "serial", List.of(30_000_000_000L, 3.0e10f) },
          { "day", List.of(LocalDate.of(2024, 1, 4)) }, { "day", List.of("2024-01-04") },
          { "day", List.of(LocalDateTime.of(2024, 1, 4, 0, 0)) }, { "day", List.of(LocalDateTime.of(2024, 1, 4, 10, 30)) },
          { "day", List.of(20240104) }, { "day", List.of(LocalDate.of(2024, 1, 4), "2024-01-09") } };

      for (final Object[] c : cases) {
        final List<?> asList = (List<?>) c[1];
        for (final Object value : List.of(asList, new LinkedHashSet<>(asList))) {
          final String options = "{ where: '" + c[0] + " IN :values' }";
          final Map<String, Object> params = Map.of("values", value);
          final Set<RID> planned = new HashSet<>(rids(neighbors(options, params, 400)));

          database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, 0f);
          try {
            final Set<RID> tested = new HashSet<>(rids(neighbors(options, params, 400)));
            // the kinds of the items are in the message: the string "3" and the integer 3 print alike
            assertThat(planned).as("%s IN %s (%s of %s)", c[0], value, value.getClass().getSimpleName(),
                asList.stream().map(v -> v.getClass().getSimpleName()).toList()).isEqualTo(tested);
          } finally {
            database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY,
                GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY.getDefValue());
          }
        }
      }
    }

    /**
     * {@code =} compares a FLOAT with a DOUBLE as the double narrows to it, so {@code weight IN [3.0f]} accepts 3.00000001 as well as
     * 3.0. A lookup of the one key the value widens to misses the others, and the listing then hid records the test accepts: it is
     * left to the test. A list of integers on the same property is still listed.
     */
    @Test
    void aFloatThatAcceptsSeveralDoublesIsNotListedByOneKey() {
      seed();
      final Random random = new Random(12578);
      final RID[] near = new RID[1];
      database.transaction(() -> near[0] = database.newDocument("Doc").set("tenant", 999).set("color", "red")
          .set("weight", 3.00000001d).set("serial", 0L).set("day", LocalDate.of(2024, 1, 1))
          .set("embedding", new float[] { random.nextFloat(), random.nextFloat(), random.nextFloat(), random.nextFloat() }).save()
          .getIdentity());

      final Map<String, Object> params = Map.of("values", List.of(3.0f));
      final String options = "{ where: 'weight IN :values' }";
      final Set<RID> planned = new HashSet<>(rids(neighbors(options, params, 400)));

      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, 0f);
      try {
        final Set<RID> tested = new HashSet<>(rids(neighbors(options, params, 400)));
        assertThat(tested).as("the test accepts the record whose weight narrows to 3.0f").contains(near[0]);
        assertThat(planned).isEqualTo(tested);
      } finally {
        database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY,
            GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY.getDefValue());
      }

      // integers on the same property are one key each, and the index lists them
      final long plansBefore = preFilterSearches();
      assertThat(rids(neighbors("{ where: 'weight IN :values' }", Map.of("values", List.of(3, 7)), 400)))
          .containsExactlyInAnyOrderElementsOf(reference("weight IN [3, 7]"));
      assertThat(preFilterSearches() - plansBefore).as("integers still take the listing").isGreaterThanOrEqualTo(1);
    }

    /** The same search with the plan on and with it off (every candidate tested): the two answers, in that order. */
    private List<Set<RID>> plannedAndTested(final String options, final Map<String, Object> params) {
      final Set<RID> planned = new HashSet<>(rids(neighbors(options, params, 400)));
      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, 0f);
      try {
        final Set<RID> tested = new HashSet<>(rids(neighbors(options, params, 400)));
        return List.of(planned, tested);
      } finally {
        database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY,
            GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY.getDefValue());
      }
    }

    @Test
    void anInOnACompositeIndexAnswersWhatThePredicateTestedOnEachRecordAnswers() {
      seed();
      database.command("sql", "CREATE INDEX ON Doc (tenant, color) NOTUNIQUE");

      final long plansBefore = preFilterSearches();
      final List<Set<RID>> answers = plannedAndTested("{ where: 'tenant IN :tenants AND color = \"red\"' }",
          Map.of("tenants", List.of(4, 5, 6, 7)));

      // tenants 4 and 6 hold red records only on even serials: i % 50 == t and i even
      assertThat(answers.get(1)).isNotEmpty().containsExactlyInAnyOrderElementsOf(
          reference("tenant IN [4, 5, 6, 7] AND color = 'red'"));
      assertThat(answers.get(0)).isEqualTo(answers.get(1));
      assertThat(preFilterSearches() - plansBefore).as("the composite index lists the IN").isGreaterThanOrEqualTo(0);
    }

    @Test
    void anInOnACaseInsensitiveIndexAnswersWhatThePredicateTestedOnEachRecordAnswers() {
      seed();
      database.command("sql", "CREATE PROPERTY Doc.label STRING");
      database.command("sql", "CREATE INDEX ON Doc (label COLLATE CI) NOTUNIQUE");
      final Random random = new Random(12578);
      database.transaction(() -> {
        final String[] labels = { "Alpha", "ALPHA", "beta", "Gamma" };
        for (int i = 0; i < labels.length; i++)
          database.newDocument("Doc").set("tenant", 900 + i).set("color", "red").set("weight", 1000d + i).set("serial", 0L)
              .set("day", LocalDate.of(2024, 1, 1)).set("label", labels[i])
              .set("embedding", new float[] { random.nextFloat(), random.nextFloat(), random.nextFloat(), random.nextFloat() })
              .save();
      });

      final List<Set<RID>> answers = plannedAndTested("{ where: 'label IN :labels' }", Map.of("labels", List.of("Alpha", "beta")));

      // the index lists "ALPHA" under the key of "Alpha" too, the test on each record does not accept it: the listing is not exact
      assertThat(answers.get(1)).hasSize(2);
      assertThat(answers.get(0)).isEqualTo(answers.get(1));
    }

    /** The FLOAT-against-DOUBLE guard is in the key lookup, so a plain equality takes it too, as a parameter and as a map. */
    @Test
    void aFloatEqualityThatAcceptsSeveralDoublesAnswersWhatThePredicateTestedOnEachRecordAnswers() {
      seed();
      final Random random = new Random(12578);
      final RID[] near = new RID[1];
      database.transaction(() -> near[0] = database.newDocument("Doc").set("tenant", 999).set("color", "red")
          .set("weight", 3.00000001d).set("serial", 0L).set("day", LocalDate.of(2024, 1, 1))
          .set("embedding", new float[] { random.nextFloat(), random.nextFloat(), random.nextFloat(), random.nextFloat() }).save()
          .getIdentity());

      final List<Set<RID>> byParameter = plannedAndTested("{ where: 'weight = :w' }", Map.of("w", 3.0f));
      assertThat(byParameter.get(1)).as("the test accepts the record whose weight narrows to 3.0f").contains(near[0]);
      assertThat(byParameter.get(0)).isEqualTo(byParameter.get(1));

      final List<Set<RID>> byMap = plannedAndTested("{ where: { weight: :w } }", Map.of("w", 3.0f));
      assertThat(byMap.get(1)).contains(near[0]);
      assertThat(byMap.get(0)).isEqualTo(byMap.get(1));
    }

    @Test
    void aLiteralListAndARepeatedValueAreAnsweredTheSame() {
      seed();
      final List<RID> expected = reference(List.of(3, 7));

      long plansBefore = preFilterSearches();
      assertThat(rids(neighbors("{ where: 'tenant IN [3, 7]' }", Map.of(), 400))).containsExactlyInAnyOrderElementsOf(expected);
      assertThat(preFilterSearches() - plansBefore).as("a literal list takes the plan").isEqualTo(2);

      plansBefore = preFilterSearches();
      assertThat(rids(neighbors("{ where: 'tenant IN :tenants' }", Map.of("tenants", List.of(3, 7, 3, 7)), 400)))
          .containsExactlyInAnyOrderElementsOf(expected);
      assertThat(preFilterSearches() - plansBefore).as("a repeated value takes the plan").isEqualTo(2);
    }

    @Test
    void aSetOfTenantsLoadsFarFewerRecordsThanTheWalk() {
      seed();
      final Map<String, Object> params = Map.of("tenants", List.of(3, 7));

      final long plannedBefore = readRecords();
      final List<RID> planned = rids(neighbors("{ where: 'tenant IN :tenants' }", params, 10));
      final long plannedReads = readRecords() - plannedBefore;

      database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, 0f);
      try {
        final long walkBefore = readRecords();
        assertThat(rids(neighbors("{ where: 'tenant IN :tenants' }", params, 10))).containsExactlyElementsOf(planned);
        final long walkReads = readRecords() - walkBefore;
        assertThat(plannedReads).as("records read by the listing, %d, and by the walk, %d", plannedReads, walkReads)
            .isLessThan(walkReads);
      } finally {
        database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY,
            GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY.getDefValue());
      }
    }

    /** Whatever the index cannot list stays the per-candidate test's, with the answer the test gives. */
    @Test
    void whatTheIndexCannotListIsStillAnsweredByTheTest() {
      seed();
      final List<Integer> many = new ArrayList<>();
      for (int t = 0; t < 15; t++)
        many.add(t);

      // fifteen tenants keep 30% of the records, more than the threshold: the walk answers
      final long plansBefore = preFilterSearches();
      assertThat(rids(neighbors("{ where: 'tenant IN :tenants' }", Map.of("tenants", many), 600)))
          .containsExactlyInAnyOrderElementsOf(reference(many));
      assertThat(preFilterSearches() - plansBefore).isZero();

      // NOT IN, an IN beside an equality on the same property, and an IN beside a conjunct the index does not hold
      final List<Integer> notIn = new ArrayList<>();
      for (int t = 2; t < TENANTS; t++)
        notIn.add(t);
      assertThat(rids(neighbors("{ where: 'tenant NOT IN :tenants' }", Map.of("tenants", notIn), 400)))
          .containsExactlyInAnyOrderElementsOf(reference("tenant IN [0, 1]"));
      assertThat(rids(neighbors("{ where: 'tenant IN :tenants AND tenant = 7' }", Map.of("tenants", List.of(3, 7)), 400)))
          .containsExactlyInAnyOrderElementsOf(reference("tenant = 7"));
      assertThat(rids(neighbors("{ where: 'tenant IN :tenants AND color = \"red\"' }", Map.of("tenants", List.of(3, 7)), 400)))
          .containsExactlyInAnyOrderElementsOf(reference("tenant IN [3, 7] AND color = 'red'"));
    }

    /**
     * Tenants 4 to 7 with red records: i % 50 == tenant and i even, so tenants 4 and 6 hold 40 red records each and 5 and 7 none,
     * 80 of 2,000 (4%), under the threshold. The composite index lists one key per value, so the plan must be taken in at least
     * one bucket, whatever the estimate of the other.
     */
    @Test
    void anInOnACompositeIndexTakesThePreFilterPlan() {
      seed();
      database.command("sql", "CREATE INDEX ON Doc (tenant, color) NOTUNIQUE");

      final long plansBefore = preFilterSearches();
      final List<RID> rows = rids(neighbors("{ where: 'tenant IN :tenants AND color = \"red\"' }",
          Map.of("tenants", List.of(4, 5, 6, 7)), 400));

      assertThat(preFilterSearches() - plansBefore).as("the composite index lists the IN").isGreaterThanOrEqualTo(1);
      assertThat(rows).hasSize(80).containsExactlyInAnyOrderElementsOf(reference("tenant IN [4, 5, 6, 7] AND color = 'red'"));
    }

    /** A list over MAX_IN_VALUES (256) values is not looked up: the per-candidate test answers, with the same rows. */
    @Test
    void aListLongerThanTheCapIsLeftToTheTest() {
      seed();
      final List<Integer> tenants = new ArrayList<>(List.of(3, 7));
      for (int t = 1_000; tenants.size() < 257; t++)
        tenants.add(t);

      final long plansBefore = preFilterSearches();
      final List<RID> rows = rids(neighbors("{ where: 'tenant IN :tenants' }", Map.of("tenants", tenants), 400));

      assertThat(preFilterSearches() - plansBefore).as("more than 256 values are not listed through the index").isZero();
      assertThat(rows).hasSize(2 * RECORDS / TENANTS).containsExactlyInAnyOrderElementsOf(reference(List.of(3, 7)));
    }

    /**
     * A FLOAT or DOUBLE value against a DECIMAL key is not one key: {@code =} reads a DECIMAL against a float or a double as that
     * number, which many decimals share. The listing is left to the test, for an equality and for an IN alike.
     */
    @Test
    void aFloatOrDoubleAgainstADecimalKeyAnswersWhatThePredicateTestedOnEachRecordAnswers() {
      seed();
      database.command("sql", "CREATE PROPERTY Doc.price DECIMAL");
      final Random random = new Random(12578);
      final RID[] exact = new RID[1];
      database.transaction(() -> {
        final String[] prices = { "3.0", "3.00000001", "3.5", "7.0" };
        for (int i = 0; i < prices.length; i++) {
          final RID rid = database.newDocument("Doc").set("tenant", 800 + i).set("color", "red").set("weight", 2000d + i)
              .set("serial", 0L).set("day", LocalDate.of(2024, 1, 1)).set("price", new BigDecimal(prices[i]))
              .set("embedding", new float[] { random.nextFloat(), random.nextFloat(), random.nextFloat(), random.nextFloat() })
              .save().getIdentity();
          if (i == 0)
            exact[0] = rid;
        }
      });
      database.command("sql", "CREATE INDEX ON Doc (price) NOTUNIQUE");

      final Object[][] cases = {
          { "price IN :values", List.of(3.0f) }, { "price IN :values", List.of(3.0d) }, { "price IN :values", List.of(3.0f, 7.0d) },
          { "price IN :values", new LinkedHashSet<>(List.of(3.0d, 7.0d)) }, { "price = :values", 3.0f }, { "price = :values", 3.0d } };
      for (final Object[] c : cases) {
        final List<Set<RID>> answers = plannedAndTested("{ where: '" + c[0] + "' }", Map.of("values", c[1]));
        assertThat(answers.get(0)).as("%s with %s", c[0], c[1]).isEqualTo(answers.get(1));
      }
      assertThat(plannedAndTested("{ where: 'price IN :values' }", Map.of("values", List.of(3.0d))).get(1))
          .as("the test accepts the decimal 3.0 for the double 3.0").contains(exact[0]);
    }

    /**
     * Only one IN is looked up; a second one, on another property, stays the test's. The listing must not be taken as exact then,
     * or the second filter would be dropped.
     */
    @Test
    void twoInsOnDifferentPropertiesAnswerWhatThePredicateTestedOnEachRecordAnswers() {
      seed();
      final String where = "{ where: 'tenant IN :tenants AND color IN :colors' }";
      // tenant 3 holds blue records only and tenant 4 red ones only (i % 50 == t, i even is red)
      final Map<String, Object> params = Map.of("tenants", List.of(3, 4), "colors", List.of("red"));
      final String condition = "tenant IN [3, 4] AND color IN ['red']";

      List<Set<RID>> answers = plannedAndTested(where, params);
      assertThat(answers.get(1)).hasSize(RECORDS / TENANTS).containsExactlyInAnyOrderElementsOf(reference(condition));
      assertThat(answers.get(0)).isEqualTo(answers.get(1));

      // with an index over both properties nothing binds the second IN either
      database.command("sql", "CREATE INDEX ON Doc (tenant, color) NOTUNIQUE");
      answers = plannedAndTested(where, params);
      assertThat(answers.get(1)).hasSize(RECORDS / TENANTS).containsExactlyInAnyOrderElementsOf(reference(condition));
      assertThat(answers.get(0)).isEqualTo(answers.get(1));
    }

    /** The IN is on the trailing property of the composite index: the key of each value is built in the second slot. */
    @Test
    void anInOnTheTrailingPropertyOfACompositeIndexAnswersWhatThePredicateTestedOnEachRecordAnswers() {
      seed();
      database.command("sql", "CREATE INDEX ON Doc (tenant, color) NOTUNIQUE");

      // tenant 4 holds red records only (i % 50 == 4 and i even), so the blue key lists nothing
      final long plansBefore = preFilterSearches();
      final List<Set<RID>> answers = plannedAndTested("{ where: 'color IN :colors AND tenant = 4' }",
          Map.of("colors", List.of("blue", "red")));

      assertThat(answers.get(1)).hasSize(RECORDS / TENANTS).containsExactlyInAnyOrderElementsOf(
          reference("color IN ['blue', 'red'] AND tenant = 4"));
      assertThat(answers.get(0)).isEqualTo(answers.get(1));
      assertThat(preFilterSearches() - plansBefore).as("the composite index lists the IN on its second property")
          .isGreaterThanOrEqualTo(1);
    }

    private List<RID> reference(final List<Integer> tenants) {
      return reference("tenant IN " + tenants);
    }

    /** The reference answer: the records the condition selects, found by a scan and not by the index. */
    private List<RID> reference(final String condition) {
      final List<RID> scope = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", "SELECT @rid FROM Doc WHERE " + condition + " AND (tenant + 0) >= 0")) {
        rs.forEachRemaining(r -> scope.add(r.getProperty("@rid")));
      }
      return scope;
    }

    private List<Result> neighbors(final String options, final Map<String, Object> params, final int k) {
      final Map<String, Object> all = new HashMap<>(params);
      all.put("q", QUERY);
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("sql",
          "SELECT expand(`vector.neighbors`('Doc[embedding]', :q, " + k + ", " + options + "))", all)) {
        rs.forEachRemaining(rows::add);
      }
      return rows;
    }

    private static List<RID> rids(final List<Result> rows) {
      final List<RID> out = new ArrayList<>(rows.size());
      for (final Result r : rows)
        out.add(r.getProperty("@rid"));
      return out;
    }

    private long readRecords() {
      return ((Number) database.getStats().get("readRecord")).longValue();
    }

    private long preFilterSearches() {
      long total = 0;
      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Doc[embedding]");
      for (final IndexInternal bucketIndex : index.getIndexesOnBuckets())
        total += ((Number) bucketIndex.getStats().getOrDefault("preFilterSearches", 0L)).longValue();
      return total;
    }
  }

  /**
   * Issue #10973: {@code vectorNeighbors} read the record of every neighbour to make its row, before the outer query had said
   * which properties it wants, so {@code SELECT @rid FROM (SELECT expand(vectorNeighbors(...)))} filled the page cache with
   * every result record, and a quantized index, whose walk reads no document, saved nothing through SQL. A row now reads its
   * record on the first property asked of it, and a projection of {@code @rid}, {@code @type} and the distance reads none.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class VectorNeighborsDeferredRecordRead extends TestHelper {
    private static final int    DIMENSIONS = 16;
    private static final String RID_ONLY   =
        "SELECT @rid AS r, distance FROM (SELECT expand(vectorNeighbors('Doc[vector]', ?, 10)))";

    @Override
    protected boolean isCheckingDatabaseIntegrity() {
      // one test leaves index entries pointing at records it removed from the bucket, on purpose
      return false;
    }

    @Test
    void aRowReadsItsRecordOnTheFirstPropertyAskedOfIt() {
      createDocs(50, "", 0);

      final List<ScoredRecordRow> rows = neighbours(query(new Random(1)));
      assertThat(rows).hasSize(10);
      for (final ScoredRecordRow row : rows) {
        assertThat(isUnread(row)).as("a row made by the search reads no record").isTrue();
        assertThat(row.get("@rid")).isEqualTo(row.getRecord().getIdentity());
        assertThat(row.get("@type")).isEqualTo("Doc");
        assertThat(row.get("distance")).isInstanceOf(Float.class);
        assertThat(isUnread(row)).as("@rid, @type and the distance read no record").isTrue();
      }

      final ScoredRecordRow first = rows.getFirst();
      assertThat(first.get("pid")).isInstanceOf(Integer.class);
      assertThat(isUnread(first)).as("a property reads the record").isFalse();
    }

    /** The reporter's measure: the page cache after the queries, against a projection that does read every record. */
    @Test
    void aRidOnlyQueryOnAQuantizedIndexLeavesTheDataPagesOutOfTheCache() {
      // ~16 KB of payload each, so the 400 records spread over ~100 pages, which the INT8 walk never reads
      createDocs(400, ", \"quantization\": \"INT8\"", 16_000);
      indexOf().buildVectorGraphNow();
      reopenDatabase();

      final List<float[]> queries = new ArrayList<>();
      final Random random = new Random(7);
      for (int i = 0; i < 30; i++)
        queries.add(query(random));

      // The walks first, through the Java API: the index pages they read are cached by the time the SQL queries run
      for (final float[] q : queries)
        assertThat(indexOf().findNeighborsFromVector(q, 10)).hasSize(10);

      final long beforeRidOnly = PageManager.INSTANCE.getReadCacheRAM();
      for (final float[] q : queries)
        assertThat(rows(RID_ONLY, q)).hasSize(10).allSatisfy(r -> assertThat(r.<RID>getProperty("r")).isNotNull());
      final long ridOnlyGrowth = PageManager.INSTANCE.getReadCacheRAM() - beforeRidOnly;

      final long beforeReading = PageManager.INSTANCE.getReadCacheRAM();
      for (final float[] q : queries)
        assertThat(rows("SELECT pid FROM (SELECT expand(vectorNeighbors('Doc[vector]', ?, 10)))", q)).hasSize(10)
            .allSatisfy(r -> assertThat(r.<Integer>getProperty("pid")).isNotNull());
      final long readingGrowth = PageManager.INSTANCE.getReadCacheRAM() - beforeReading;

      // Self-check: a projection that reads the records does fill the cache, so the pages were not cached already
      assertThat(readingGrowth).as("pages the records of the answers occupy").isGreaterThan(10L * 64 * 1024);
      assertThat(ridOnlyGrowth).as("pages the @rid-only queries brought into the cache").isLessThan(readingGrowth / 10);
    }

    /** The agreed trade: a row whose record is gone behind the index's back reads as a record with no properties. */
    @Test
    void aRecordRemovedFromItsBucketBehindTheIndexAnswersNoProperty() {
      createDocs(30, "", 0);
      indexOf().buildVectorGraphNow();
      final float[] q = new float[DIMENSIONS];

      final RID nearest = rows(RID_ONLY, q).getFirst().getProperty("r");
      database.transaction(() -> ((LocalBucket) database.getSchema().getBucketById(nearest.getBucketId())).deleteRecord(nearest));

      // The index still answers it: only reading the record could tell, and nothing reads it
      assertThat(rows(RID_ONLY, q)).extracting(r -> r.<RID>getProperty("r")).contains(nearest);
      // A projection that reads it is answered, not failed
      final List<Result> withPid = rows("SELECT @rid AS r, pid FROM (SELECT expand(vectorNeighbors('Doc[vector]', ?, 10)))", q);
      assertThat(withPid).hasSize(10);
      assertThat(withPid).filteredOn(r -> nearest.equals(r.getProperty("r"))).singleElement()
          .satisfies(r -> assertThat(r.<Object>getProperty("pid")).isNull());
      assertThat(withPid).filteredOn(r -> !nearest.equals(r.getProperty("r"))).allSatisfy(r -> assertThat(r.<Object>getProperty("pid")).isNotNull());
    }

    /**
     * Issue #11202: the row of a record gone behind the index's back takes one of the {@code limit} places, so the answer holds one
     * real neighbour fewer. It is reported once per row however many properties are read, and {@code REBUILD INDEX}, the repair the
     * report names, gives the real neighbour its place back.
     */
    @Test
    void aRecordGoneBehindTheIndexIsReportedAndRebuildIndexRepairsTheAnswer() {
      createDocs(30, "", 0);
      indexOf().buildVectorGraphNow();
      final float[] q = new float[DIMENSIONS];
      final String withPid = "SELECT @rid AS r, pid, payload, vector FROM (SELECT expand(vectorNeighbors('Doc[vector]', ?, 10)))";

      final List<RID> before = new ArrayList<>();
      rows(withPid, q).forEach(r -> before.add(r.getProperty("r")));
      final RID nearest = before.getFirst();
      // the neighbour that has the 11th place while every record is there
      final List<RID> eleven = new ArrayList<>();
      rows("SELECT @rid AS r FROM (SELECT expand(vectorNeighbors('Doc[vector]', ?, 11)))", q).forEach(r -> eleven.add(r.getProperty("r")));
      final RID eleventh = eleven.getLast();
      assertThat(before).doesNotContain(eleventh);

      database.transaction(() -> ((LocalBucket) database.getSchema().getBucketById(nearest.getBucketId())).deleteRecord(nearest));

      final long reportedBefore = StaleVectorEntryReporter.getTotalReported();
      final List<Result> damaged = rows(withPid, q);
      assertThat(damaged).hasSize(10).extracting(r -> r.<RID>getProperty("r")).contains(nearest).doesNotContain(eleventh);
      // three properties read off the row, one report
      assertThat(StaleVectorEntryReporter.getTotalReported() - reportedBefore).isEqualTo(1L);

      database.command("sql", "REBUILD INDEX `Doc[vector]`");
      indexOf().buildVectorGraphNow();

      final List<Result> repaired = rows(withPid, q);
      assertThat(repaired).hasSize(10).allSatisfy(r -> assertThat(r.<Object>getProperty("pid")).isNotNull());
      assertThat(repaired).extracting(r -> r.<RID>getProperty("r")).doesNotContain(nearest).contains(eleventh)
          .containsAll(before.subList(1, 10));
    }

    /**
     * Issue #11202 (found by CodeRabbit): a delete committed after the search made a row and before the row was first read takes the
     * vector out of the index as well, so the row finds its record gone and the index is not damaged: nothing is reported.
     */
    @Test
    void aDeleteCommittedBetweenTheSearchAndTheReadIsNotReportedAsDamage() {
      createDocs(30, "", 0);
      indexOf().buildVectorGraphNow();
      final List<ScoredRecordRow> rows = neighbours(new float[DIMENSIONS]);
      final ScoredRecordRow first = rows.getFirst();
      assertThat(isUnread(first)).isTrue();

      database.transaction(() -> first.getRecord().getIdentity().asDocument().delete());

      final long reportedBefore = StaleVectorEntryReporter.getTotalReported();
      assertThat(first.get("pid")).isNull();
      assertThat(StaleVectorEntryReporter.getTotalReported()).isEqualTo(reportedBefore);
    }

    /**
     * Issue #11202 (found by CodeRabbit): a record the open transaction deleted is not gone yet. It is not reported (the committed index
     * still holds the vector until the commit), and once the transaction rolls back the row reads the record again.
     */
    @Test
    void aDeleteOfTheOpenTransactionIsNotReportedAndARollbackBringsTheRowBack() {
      createDocs(30, "", 0);
      indexOf().buildVectorGraphNow();

      database.begin();
      final List<ScoredRecordRow> rows = neighbours(new float[DIMENSIONS]);
      final ScoredRecordRow first = rows.getFirst();
      assertThat(isUnread(first)).isTrue();
      first.getRecord().getIdentity().asDocument().delete();

      final long reportedBefore = StaleVectorEntryReporter.getTotalReported();
      assertThat(first.get("pid")).isNull();
      assertThat(StaleVectorEntryReporter.getTotalReported()).isEqualTo(reportedBefore);
      database.rollback();

      assertThat(first.get("pid")).isInstanceOf(Integer.class);
    }

    /**
     * Issue #14881: a commit deleted a ranked record after the search made its row, and an insert took its RID before the row was read.
     * The read loaded the inserted record, and the row answered its properties next to the distance of the record ranked. It answers no
     * property now, as for a delete, and the {@code record} key does not hand the other record on.
     */
    @Test
    void aRecordThatTookTheRidOfARankedOneIsNotAnsweredForIt() {
      createDocs(30, "", 0);
      indexOf().buildVectorGraphNow();
      // the vector of the record created last, so the nearest row is of the last slot of the page, the one the next insert takes
      final List<Result> rows = rows("SELECT expand(vectorNeighbors('Doc[vector]', ?, 10))", vectorOfPid(29));
      assertThat(rows).hasSize(10);
      final Result replacedRow = rows.getFirst();
      final RID ranked = replacedRow.getProperty("@rid");
      assertThat(replacedRow.<Float>getProperty("distance")).isEqualTo(0.0f);

      database.transaction(() -> ranked.asDocument().delete());
      final RID[] taken = new RID[1];
      database.transaction(() -> taken[0] = database.newDocument("Doc").set("pid", 1_000, "vector", vectorOfPid(0)).save().getIdentity());
      // self-check: the insert took the RID of the record the search ranked
      assertThat(taken[0]).isEqualTo(ranked);

      assertThat(replacedRow.<Object>getProperty("pid")).isNull();
      assertThat(replacedRow.<Object>getProperty("vector")).isNull();
      assertThat(replacedRow.<Object>getProperty(ScoredRecordRow.RECORD)).isNull();
      assertThat(replacedRow.<RID>getProperty("@rid")).isEqualTo(ranked);
      // the other rows read their own records
      assertThat(rows.subList(1, 10)).allSatisfy(r -> assertThat(r.<Integer>getProperty("pid")).isNotNull().isNotEqualTo(1_000));
    }

    /** Issue #14881: the same, read through the eager copy that {@code SELECT *} and the JSON of a row take. */
    @Test
    void aRecordThatTookTheRidOfARankedOneIsNotCopiedIntoTheRow() {
      createDocs(30, "", 0);
      indexOf().buildVectorGraphNow();
      final ScoredRecordRow first = neighbours(vectorOfPid(29)).getFirst();
      final RID ranked = first.getRecord().getIdentity();
      assertThat(isUnread(first)).isTrue();

      database.transaction(() -> ranked.asDocument().delete());
      final RID[] taken = new RID[1];
      database.transaction(() -> taken[0] = database.newDocument("Doc").set("pid", 1_000, "vector", vectorOfPid(0)).save().getIdentity());
      assertThat(taken[0]).isEqualTo(ranked);

      // the record key is an entry of the copy for a replaced record, so a copy of the row keeps answering null for it
      assertThat(first.keySet()).containsExactlyInAnyOrder("@rid", "@type", "distance", ScoredRecordRow.RECORD);
      assertThat(first.get("pid")).isNull();
      assertThat(first.get(ScoredRecordRow.RECORD)).isNull();
      assertThat(new LinkedHashMap<>(first)).containsEntry(ScoredRecordRow.RECORD, null);
    }

    /**
     * Issue #14881: a row whose eager copy was built once the replacement was found (here by {@code size()}) answered the record key
     * with the record that took the RID, and handed it on again through {@code remove}.
     */
    @Test
    void theRecordKeyOfAReplacedRowAnswersNullOnceTheRowIsCopied() {
      createDocs(30, "", 0);
      indexOf().buildVectorGraphNow();
      final ScoredRecordRow first = neighbours(vectorOfPid(29)).getFirst();
      final RID ranked = first.getRecord().getIdentity();
      assertThat(isUnread(first)).isTrue();

      database.transaction(() -> ranked.asDocument().delete());
      final RID[] taken = new RID[1];
      database.transaction(() -> taken[0] = database.newDocument("Doc").set("pid", 1_000, "vector", vectorOfPid(0)).save().getIdentity());
      assertThat(taken[0]).isEqualTo(ranked);

      // the first read is the eager copy
      assertThat(first.size()).isEqualTo(4);
      assertThat(first.get(ScoredRecordRow.RECORD)).isNull();
      assertThat(first.containsKey(ScoredRecordRow.RECORD)).isTrue();
      assertThat(first.remove(ScoredRecordRow.RECORD)).isNull();
      assertThat(first.get(ScoredRecordRow.RECORD)).isNull();
    }

    /**
     * Issue #14881: an update that gave the ranked record another vector since the search makes the distance of the row that of no
     * vector the record has: the row answers no property, as for a record that took the RID.
     */
    @Test
    void aRowWhoseRecordAnUpdateGaveAnotherVectorAnswersNoProperty() {
      createDocs(30, "", 0);
      indexOf().buildVectorGraphNow();
      final ScoredRecordRow first = neighbours(vectorOfPid(29)).getFirst();
      final RID ranked = first.getRecord().getIdentity();
      assertThat(isUnread(first)).isTrue();
      final int[] idsBefore = indexOf().liveVectorIdsOf(ranked);

      database.transaction(() -> ranked.asDocument().modify().set("vector", vectorOfPid(0)).save());
      // self-check: the update gave the record a vector of another id
      assertThat(indexOf().liveVectorIdsOf(ranked)).isNotEmpty().isNotEqualTo(idsBefore);

      assertThat(first.get("pid")).isNull();
      assertThat(first.get(ScoredRecordRow.RECORD)).isNull();
    }

    /**
     * The check of issue #14881 follows the vector the search scored into the locations a rebuild published anew between the row
     * and its read (issue #15392): the rebuild keeps the ids, and the row answers its record.
     */
    @Test
    void aRowReadsItsRecordAfterARebuildPublishedTheLocationsAnew() {
      createDocs(30, "", 0);
      indexOf().buildVectorGraphNow();
      final ScoredRecordRow first = neighbours(vectorOfPid(29)).getFirst();
      assertThat(isUnread(first)).isTrue();
      final Object numbering = indexOf().vectorIdNumbering();

      indexOf().buildVectorGraphNow();
      // self-check: the rebuild published a new location index
      assertThat(indexOf().vectorIdNumbering()).isNotSameAs(numbering);

      assertThat(first.get("pid")).isEqualTo(29);
      assertThat(first.get(ScoredRecordRow.RECORD)).isNotNull();
    }

    /**
     * The check of issue #14881 does not mistake a compaction for a replacement: it renumbers every vector id (issue #5870), so the id
     * the row was scored by is not the one its record has afterwards, and the check follows it (issue #15392).
     */
    @Test
    void aRowReadsItsRecordAfterACompactionRenumberedTheIds() throws Exception {
      createDocs(30, "", 0);
      // the records holding the lowest ids go, so the compaction gives every other record a lower one
      database.transaction(() -> database.command("sql", "DELETE FROM Doc WHERE pid < 5"));
      indexOf().buildVectorGraphNow();
      final ScoredRecordRow first = neighbours(vectorOfPid(29)).getFirst();
      final RID ranked = first.getRecord().getIdentity();
      assertThat(isUnread(first)).isTrue();
      final int[] idsBefore = indexOf().liveVectorIdsOf(ranked);

      indexOf().scheduleCompaction();
      assertThat(indexOf().compact()).isTrue();
      // self-check: the compaction renumbered the record's vector
      assertThat(indexOf().liveVectorIdsOf(ranked)).isNotEqualTo(idsBefore);

      assertThat(first.get("pid")).isEqualTo(29);
    }

    /** The check of issue #14881 does not mistake an update of the record that kept its vector for a replacement. */
    @Test
    void aRowReadsAnUpdateOfItsRecordThatKeptTheVector() {
      createDocs(30, "", 0);
      indexOf().buildVectorGraphNow();
      final ScoredRecordRow first = neighbours(vectorOfPid(29)).getFirst();
      final RID ranked = first.getRecord().getIdentity();
      assertThat(isUnread(first)).isTrue();

      database.transaction(() -> ranked.asDocument().modify().set("payload", "updated").save());

      assertThat(first.get("payload")).isEqualTo("updated");
      assertThat(first.get("pid")).isEqualTo(29);
      assertThat(first.get(ScoredRecordRow.RECORD)).isNotNull();
    }

    /** A delete through the API takes the vector out of the index in its own commit: the deferred row never sees it. */
    @Test
    void aCommittedDeleteCostsNoAnswerRow() {
      createDocs(30, "", 0);
      indexOf().buildVectorGraphNow();
      final float[] q = new float[DIMENSIONS];
      final List<RID> before = new ArrayList<>();
      rows(RID_ONLY, q).forEach(r -> before.add(r.getProperty("r")));

      database.transaction(() -> before.getFirst().asDocument().delete());

      assertThat(indexOf().hasLiveVector(before.getFirst())).isFalse();
      assertThat(indexOf().hasLiveVector(before.get(1))).isTrue();
      final List<RID> after = new ArrayList<>();
      rows(RID_ONLY, q).forEach(r -> after.add(r.getProperty("r")));
      assertThat(after).hasSize(10).doesNotContain(before.getFirst()).containsAll(before.subList(1, 10));
    }

    /** A read listener sees, and can veto, every record the search hands out: its records are read as before. */
    @Test
    void aReadListenerKeepsTheRecordsRead() {
      createDocs(30, "", 0);
      final AfterRecordReadListener listener = record -> record;
      database.getSchema().getType("Doc").getEvents().registerListener(listener);
      try {
        assertThat(neighbours(new float[DIMENSIONS])).hasSize(10).allSatisfy(row -> assertThat(isUnread(row)).isFalse());
      } finally {
        database.getSchema().getType("Doc").getEvents().unregisterListener(listener);
      }
    }

    /** The calling transaction answers its own rows from what it queued: they are read as before. */
    @Test
    void anIndexTheTransactionWroteToKeepsTheRecordsRead() {
      createDocs(30, "", 0);
      database.transaction(() -> {
        database.newDocument("Doc").set("pid", 1_000, "payload", "", "vector", new float[DIMENSIONS]).save();
        final List<ScoredRecordRow> rows = neighbours(new float[DIMENSIONS]);
        assertThat(rows).hasSize(10).allSatisfy(row -> assertThat(isUnread(row)).isFalse());
        assertThat(rows).extracting(row -> row.get("pid")).contains(1_000);
      });
    }

    private void createDocs(final int count, final String extraMetadata, final int payloadSize) {
      database.command("sql", "CREATE DOCUMENT TYPE Doc BUCKETS 1");
      database.command("sql", "CREATE PROPERTY Doc.pid INTEGER");
      database.command("sql", "CREATE PROPERTY Doc.payload STRING");
      database.command("sql", "CREATE PROPERTY Doc.vector ARRAY_OF_FLOATS");
      database.command("sql", "CREATE INDEX ON Doc (vector) LSM_VECTOR METADATA { \"dimensions\": " + DIMENSIONS
          + ", \"similarity\": \"EUCLIDEAN\"" + extraMetadata + " }");
      final String payload = "x".repeat(payloadSize);
      final Random random = new Random(42);
      database.transaction(() -> {
        for (int i = 0; i < count; i++)
          database.newDocument("Doc").set("pid", i, "payload", payload, "vector", query(random)).save();
      });
    }

    private List<ScoredRecordRow> neighbours(final float[] q) {
      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase(database);
      final Object result = new SQLFunctionVectorNeighbors().execute(null, null, null, new Object[] { "Doc[vector]", q, 10 }, context);
      final List<ScoredRecordRow> rows = new ArrayList<>();
      for (final Object row : (List<?>) result)
        rows.add((ScoredRecordRow) row);
      return rows;
    }

    private List<Result> rows(final String sql, final float[] q) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", sql, q)) {
        rs.forEachRemaining(rows::add);
      }
      return rows;
    }

    private LSMVectorIndex indexOf() {
      return (LSMVectorIndex) ((TypeIndex) database.getSchema().getIndexByName("Doc[vector]")).getIndexesOnBuckets()[0];
    }

    private static boolean isUnread(final ScoredRecordRow row) {
      return ((BaseRecord) row.getRecord()).getBuffer() == null;
    }

    private static float[] query(final Random random) {
      final float[] v = new float[DIMENSIONS];
      for (int i = 0; i < DIMENSIONS; i++)
        v[i] = random.nextFloat();
      return v;
    }

    /** The vector {@link #createDocs} gives the record of {@code pid}. */
    private static float[] vectorOfPid(final int pid) {
      final Random random = new Random(42);
      float[] v = null;
      for (int i = 0; i <= pid; i++)
        v = query(random);
      return v;
    }
  }

  /**
   * Issue #13232: a named parameter that a {@code where} condition string mentions but nobody supplied was read as NULL, so the
   * search answered no rows without a word, where the same condition in a {@code SELECT} raises (issue #11098). It is refused
   * now, on {@code vector.neighbors}, {@code vector.sparseNeighbors} and the Cypher procedures that take the same option.
   */
  @Nested
  class MissingWhereParameter extends TestHelper {
    private static final float[] QUERY = { 1.0f, 0.0f, 0.0f, 0.0f };
    private static final String  SQL   = "SELECT k FROM (SELECT expand(`vector.neighbors`('C[embedding]', :q, 6, %s)))";
    private static final String  CYPHER = "CALL db.index.vector.queryNodes('C[embedding]', 6, $q, %s) YIELD node RETURN node.k AS k";
    private static final String  SPARSE = "SELECT k FROM (SELECT expand(`vector.sparseNeighbors`('C[tokens,weights]', [0], [1.0], 6, %s)))";
    private static final String  TEXT   = "CALL db.index.fulltext.queryNodes('C[content]', 'common', %s) YIELD node RETURN node.k AS k";

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.command("sql", "CREATE VERTEX TYPE C");
        database.command("sql", "CREATE PROPERTY C.tenant STRING");
        database.command("sql", "CREATE PROPERTY C.k INTEGER");
        database.command("sql", "CREATE PROPERTY C.content STRING");
        database.command("sql", "CREATE PROPERTY C.embedding ARRAY_OF_FLOATS");
        database.command("sql", "CREATE PROPERTY C.tokens ARRAY_OF_INTEGERS");
        database.command("sql", "CREATE PROPERTY C.weights ARRAY_OF_FLOATS");
        database.command("sql", "CREATE INDEX ON C (embedding) LSM_VECTOR METADATA { dimensions: 4, similarity: 'COSINE' }");
        database.command("sql", "CREATE INDEX ON C (tokens, weights) LSM_SPARSE_VECTOR METADATA { dimensions: 16 }");
        database.command("sql", "CREATE INDEX ON C (content) FULL_TEXT");
      });
      // tenant a: k = 1, 3, 5; tenant b: k = 0, 2, 4
      database.transaction(() -> {
        for (int i = 0; i < 6; i++)
          database.newVertex("C")
              .set("tenant", i % 2 == 1 ? "a" : "b")
              .set("k", i)
              .set("content", "common words " + i)
              .set("embedding", new float[] { 1.0f, 0.1f * i, 0.0f, 0.0f })
              .set("tokens", new int[] { 0, 1 + i })
              .set("weights", new float[] { 1.0f, 0.5f })
              .save();
      });
    }

    private List<Integer> ks(final String language, final String text, final Map<String, Object> params) {
      final List<Integer> out = new ArrayList<>();
      try (final ResultSet rs = database.query(language, text, params)) {
        rs.forEachRemaining(r -> out.add(((Number) r.getProperty("k")).intValue()));
      }
      return out;
    }

    private Map<String, Object> params(final String name, final Object value) {
      final Map<String, Object> params = new HashMap<>();
      params.put("q", QUERY);
      if (name != null)
        params.put(name, value);
      return params;
    }

    @Test
    void anAbsentOptionStillSearchesEverything() {
      assertThat(ks("sql", SQL.formatted("{}"), params(null, null))).containsExactlyInAnyOrder(0, 1, 2, 3, 4, 5);
      assertThat(ks("sql", SQL.formatted("{ efSearch: 50 }"), params(null, null))).containsExactlyInAnyOrder(0, 1, 2, 3, 4, 5);
      assertThat(ks("sql", SQL.formatted(":o"), params("o", null))).containsExactlyInAnyOrder(0, 1, 2, 3, 4, 5);
      assertThat(ks("opencypher", CYPHER.formatted("{}"), params(null, null))).containsExactlyInAnyOrder(0, 1, 2, 3, 4, 5);
      assertThat(ks("sql", SPARSE.formatted("{}"), params(null, null))).containsExactlyInAnyOrder(0, 1, 2, 3, 4, 5);
      assertThat(ks("opencypher", TEXT.formatted("{}"), params(null, null))).containsExactlyInAnyOrder(0, 1, 2, 3, 4, 5);
      assertThat(ks("opencypher", TEXT.formatted("{limit: 10}"), params(null, null))).containsExactlyInAnyOrder(0, 1, 2, 3, 4, 5);
    }

    @Test
    void anOptionGivenAsNullStaysTheAbsentOption() {
      // The contract pinned with issue #8959 (VectorNeighborsArgumentsTest): only a value can restrict the search, and a null
      // one is the option left out. The check of the condition's parameters must not change it
      assertThat(ks("sql", SQL.formatted("{ where: :w }"), params("w", null))).containsExactlyInAnyOrder(0, 1, 2, 3, 4, 5);
      assertThat(ks("sql", SQL.formatted("{ filter: :f }"), params("f", null))).containsExactlyInAnyOrder(0, 1, 2, 3, 4, 5);
      assertThat(ks("opencypher", CYPHER.formatted("{where: $w}"), params("w", null))).containsExactlyInAnyOrder(0, 1, 2, 3, 4, 5);
    }

    @Test
    void aSetOptionStillConfinesTheSearch() {
      assertThat(ks("sql", SQL.formatted("{ where: :w }"), params("w", "tenant = 'a'"))).containsExactlyInAnyOrder(1, 3, 5);
      assertThat(ks("sql", SQL.formatted("{ where: { tenant: :t } }"), params("t", "a"))).containsExactlyInAnyOrder(1, 3, 5);
      // a null VALUE inside the map is a value: no record has a null tenant
      assertThat(ks("sql", SQL.formatted("{ where: { tenant: :t } }"), params("t", null))).isEmpty();
      assertThat(ks("sql", SQL.formatted("{ filter: :f }"), params("f", List.of()))).isEmpty();
      assertThat(ks("opencypher", CYPHER.formatted("{where: $w}"), params("w", "tenant = 'a'"))).containsExactlyInAnyOrder(1, 3, 5);
    }

    @Test
    void aMissingNamedParameterOfAWhereConditionIsRefused() {
      assertThatThrownBy(() -> ks("sql", "SELECT k FROM C WHERE tenant = :tn", params(null, null)))
          .isInstanceOf(CommandParameterMissingException.class).hasMessageContaining("tn");

      assertThatThrownBy(() -> ks("sql", SQL.formatted("{ where: 'tenant = :tn' }"), params(null, null)))
          .isInstanceOf(CommandParameterMissingException.class).hasMessageContaining("tn");
      assertThatThrownBy(() -> ks("opencypher", CYPHER.formatted("{where: 'tenant = :tn'}"), params(null, null)))
          .isInstanceOf(CommandParameterMissingException.class).hasMessageContaining("tn");
      assertThatThrownBy(() -> ks("sql", SPARSE.formatted("{ where: 'tenant = :tn' }"), params(null, null)))
          .isInstanceOf(CommandParameterMissingException.class).hasMessageContaining("tn");
      assertThatThrownBy(() -> ks("opencypher", TEXT.formatted("{where: 'tenant = :tn'}"), params(null, null)))
          .isInstanceOf(CommandParameterMissingException.class).hasMessageContaining("tn");
      // every missing name is reported, the bound one is not
      assertThatThrownBy(() -> ks("sql", SQL.formatted("{ where: 'tenant = :tn AND k > :low AND k < :high' }"), params("low", 0)))
          .isInstanceOf(CommandParameterMissingException.class).hasMessageContaining("tn").hasMessageContaining("high")
          .satisfies(e -> assertThat(e.getMessage()).doesNotContain("low"));
      // inside a subquery of the condition too
      assertThatThrownBy(
          () -> ks("sql", SQL.formatted("{ where: 'k IN (SELECT k FROM C WHERE tenant = :tn)' }"), params(null, null)))
          .isInstanceOf(CommandParameterMissingException.class).hasMessageContaining("tn");
    }

    @Test
    void anEmptyFilterDoesNotExcuseAMissingParameter() {
      // the empty filter answers nothing by itself, and used to answer before the condition was read
      assertThatThrownBy(() -> ks("sql", SQL.formatted("{ filter: [], where: 'tenant = :tn' }"), params(null, null)))
          .isInstanceOf(CommandParameterMissingException.class).hasMessageContaining("tn");
      assertThatThrownBy(() -> ks("opencypher", CYPHER.formatted("{filter: [], where: 'tenant = :tn'}"), params(null, null)))
          .isInstanceOf(CommandParameterMissingException.class).hasMessageContaining("tn");
      assertThat(ks("sql", SQL.formatted("{ filter: [], where: 'tenant = :tn' }"), params("tn", "a"))).isEmpty();
      assertThat(ks("sql", SQL.formatted("{ filter: [], where: { tenant: 'a' } }"), params(null, null))).isEmpty();
    }

    @Test
    void aWhereParameterIsBoundByItsNameNotByThePositionItHasInTheCondition() {
      // `:tn` is the first placeholder of the condition, parsed on its own: the query's first positional value is not its value
      assertThatThrownBy(() -> {
        try (final ResultSet rs = database.query("sql",
            "SELECT k FROM (SELECT expand(`vector.neighbors`('C[embedding]', ?, 6, { where: 'tenant = :tn' })))", QUERY)) {
          rs.forEachRemaining(r -> {
          });
        }
      }).isInstanceOf(CommandParameterMissingException.class).hasMessageContaining("tn");
    }

    @Test
    void aWhereParameterBoundToNullIsAValue() {
      assertThat(ks("sql", SQL.formatted("{ where: 'tenant = :tn' }"), params("tn", null))).isEmpty();
      assertThat(ks("sql", SQL.formatted("{ where: 'tenant = :tn' }"), params("tn", "a"))).containsExactlyInAnyOrder(1, 3, 5);
      assertThat(ks("sql", SQL.formatted("{ where: 'tenant = :tn' }"), params(":tn", "a"))).containsExactlyInAnyOrder(1, 3, 5);
      assertThat(ks("opencypher", CYPHER.formatted("{where: 'tenant = :tn'}"), params("tn", "a"))).containsExactlyInAnyOrder(1, 3,
          5);
      assertThat(ks("sql", SQL.formatted("{ where: 'k IN (SELECT k FROM C WHERE tenant = :tn)' }"), params("tn", "a")))
          .containsExactlyInAnyOrder(1, 3, 5);
    }
  }
}
