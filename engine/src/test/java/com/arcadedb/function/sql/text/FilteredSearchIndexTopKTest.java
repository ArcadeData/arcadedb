/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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
package com.arcadedb.function.sql.text;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.fulltext.FullTextPostingsReuse;
import com.arcadedb.index.fulltext.FullTextRecordScorer;
import com.arcadedb.index.fulltext.FullTextSearch;
import com.arcadedb.query.sql.SQLQueryEngine;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.IndexedFunctionPushdown;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.query.sql.method.AbstractSQLMethod;
import com.arcadedb.query.sql.method.DefaultSQLMethodFactory;
import com.arcadedb.query.sql.parser.FromClause;
import com.arcadedb.query.sql.parser.SelectStatement;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntPredicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code SEARCH_INDEX(...) = true AND <filter> [ORDER BY $score DESC] [SKIP s] LIMIT k}: the search starts from the limit and goes
 * on past it in order, so the answer must be exactly the complete ranking filtered and cut, for any share of rows the filter
 * rejects, including a filter that rejects the best matches, after deletes and updates, with ties, in one bucket or many.
 */
class FilteredSearchIndexTopKTest extends TestHelper {
  private static final String SCORED = "SELECT @rid AS rid, $score AS score, n FROM Doc WHERE SEARCH_INDEX('Doc[body]', :q) = true";

  private record Row(RID rid, float score, int n) {
  }

  /** Filters by the share of rows they reject, and one that rejects the shortest documents, which BM25 ranks first. */
  private static final Map<String, IntPredicate> FILTERS = Map.of( //
      "n % 100 <> 0", n -> n % 100 != 0, //
      "n % 2 = 0", n -> n % 2 == 0, //
      "n % 100 = 0", n -> n % 100 == 0, //
      "n >= 1500", n -> n >= 1500);

  @ParameterizedTest
  @CsvSource({ "1,16,2000,mixed", "2,1,1500,mixed", "3,8,2000,ties", "4,4,1200,mixed" })
  void filteredLimitedAnswerIsTheCompleteRankingFilteredAndCut(final long seed, final int buckets, final int docs,
      final String shape) {
    final Random rnd = new Random(seed);
    createCorpus(rnd, buckets, docs, shape);
    int checks = check(rnd, "after the load");

    database.transaction(() -> {
      for (int i = 0; i < docs / 10; i++)
        database.command("sql", "DELETE FROM Doc WHERE n = ?", rnd.nextInt(docs));
      for (int i = 0; i < docs / 10; i++)
        database.command("sql", "UPDATE Doc SET body = ? WHERE n = ?", body(rnd, docs, rnd.nextInt(docs), shape), rnd.nextInt(docs));
    });
    checks += check(rnd, "after deletes and updates");
    assertThat(checks).isGreaterThan(500);
  }

  @Test
  void aFilterAfterTheSearchKeepsTheLimitAndNeedsNoSort() {
    createCorpus(new Random(7), 8, 3000, "mixed");
    final String sql = SCORED + " AND n % 100 <> 0 ORDER BY $score DESC LIMIT 50";
    final String plan = database.query("sql", "EXPLAIN " + sql, Map.of("q", "w1 w3 w7 w20")).getExecutionPlan().orElseThrow()
        .prettyPrint(0, 2);
    assertThat(plan).contains("(best 50 needed)").doesNotContain("ORDER BY");

    // rows the filter rejects are replaced from the complete search, at most once per statement
    final long before = FullTextFunctionSearch.getCompleteSearchesForTesting();
    final List<Row> rows = rows(sql, "w1 w3 w7 w20");
    assertThat(FullTextFunctionSearch.getCompleteSearchesForTesting() - before).isLessThanOrEqualTo(1L);
    assertThat(rows).isEqualTo(expected("w1 w3 w7 w20", FILTERS.get("n % 100 <> 0"), 0, 50));
  }

  @Test
  void theCompleteSearchAfterTheLimitScoresThePostingsAlreadyRead() {
    createCorpus(new Random(11), 8, 3000, "mixed");
    // 99 % of the rows rejected: the 50 best are used up, and the complete search continues from the postings already read
    final String sql = SCORED + " AND n % 100 = 0 ORDER BY $score DESC LIMIT 50";
    final List<Row> expected = expected("w1 w2 w4", FILTERS.get("n % 100 = 0"), 0, 50);
    final long searches = FullTextFunctionSearch.getCompleteSearchesForTesting();
    final long reused = FullTextPostingsReuse.getReusedReadsForTesting();
    assertThat(rows(sql, "w1 w2 w4")).isEqualTo(expected);
    assertThat(FullTextFunctionSearch.getCompleteSearchesForTesting() - searches).isEqualTo(1L);
    assertThat(FullTextPostingsReuse.getReusedReadsForTesting() - reused).isEqualTo(1L);
  }

  @Test
  void aSecondSearchInTheFilterKeepsTheSortItsScoreNeeds() {
    createCorpus(new Random(9), 4, 1500, "mixed");
    // the second search sets $score on every row it keeps, so its own ranking, not the fetch's, decides the order
    final String both = "SELECT @rid AS rid, $score AS score, n FROM Doc WHERE SEARCH_INDEX('Doc[body]', :q) = true"
        + " AND SEARCH_INDEX('Doc[body]', 'w2 w5') = true ORDER BY $score DESC";
    for (final String q : new String[] { "w0 w1", "w3", "w1 w9 w14" }) {
      final List<Row> all = rows(both, q);
      for (final int limit : new int[] { 1, 10, 50 })
        assertThat(rows(both + " LIMIT " + limit, q)).as("q='%s' LIMIT %d", q, limit)
            .isEqualTo(all.subList(0, Math.min(limit, all.size())));
    }
  }

  @Test
  void aScoringCallNestedInTheFilterKeepsTheSortItsScoreNeeds() {
    createCorpus(new Random(13), 4, 1500, "mixed");
    // a search nested in another call runs on every row the filter evaluates and sets $score as a bare one does
    for (final String filter : new String[] { "ifnull(SEARCH_INDEX('Doc[body]', 'w2 w5'), false) = true",
        "(SEARCH_INDEX('Doc[body]', 'w2 w5') = true) = true", "SEARCH_FIELDS(['body'], 'w2 w5') = true",
        "ifnull(SEARCH_FIELDS(['body'], 'w2 w5'), false) = true",
        // eval() runs a condition the planner cannot see, and a search in it sets $score too
        "eval(\"SEARCH_INDEX('Doc[body]', 'w2 w5') = true\") = true" }) {
      final String sql = SCORED + " AND " + filter + " ORDER BY $score DESC";
      final List<Row> all = rows(sql, "w0 w1");
      assertThat(all).as(filter).isNotEmpty();
      for (final int limit : new int[] { 1, 3, 10, 50 })
        assertThat(rows(sql + " LIMIT " + limit, "w0 w1")).as("%s LIMIT %d", filter, limit)
            .isEqualTo(all.subList(0, Math.min(limit, all.size())));
    }
    // a call that sets no score, at any depth, keeps the limit
    final String plain = SCORED + " AND ifnull(n, 0) % 100 <> 0 ORDER BY $score DESC LIMIT 50";
    assertThat(database.query("sql", "EXPLAIN " + plain, Map.of("q", "w0 w1")).getExecutionPlan().orElseThrow().prettyPrint(0, 2))
        .contains("(best 50 needed)").doesNotContain("ORDER BY");
  }

  /** Sets {@code $score} from the value it is applied to, as a method an application registers may. */
  private static final class RankByNumber extends AbstractSQLMethod {
    static final String NAME = "rankbynumber";

    RankByNumber() {
      super(NAME, 0, 0);
    }

    @Override
    public Object execute(final Object value, final Identifiable currentRecord, final CommandContext context, final Object[] params) {
      context.setVariable("$score", 1f / (1f + ((Number) value).floatValue()));
      return value;
    }
  }

  @Test
  void aMethodTransformDispatchesByNameKeepsTheSortItsScoreNeeds() {
    createCorpus(new Random(19), 4, 1500, "mixed");
    // transform() resolves the method it applies from its argument at run time: the planner cannot see that this one sets $score
    final DefaultSQLMethodFactory methods = DefaultSQLMethodFactory.getInstance();
    methods.register(RankByNumber.NAME, new RankByNumber());
    try {
      final String sql = SCORED + " AND [n].transform('" + RankByNumber.NAME + "').size() = 1 ORDER BY $score DESC";
      final List<Row> all = rows(sql, "w0 w1");
      assertThat(all).hasSizeGreaterThan(50);
      // the method's score ranks the rows, so the best match of the search is no longer the first row
      for (int i = 1; i < all.size(); i++)
        assertThat(all.get(i).n).isGreaterThan(all.get(i - 1).n);
      for (final int limit : new int[] { 1, 3, 10, 50 })
        assertThat(rows(sql + " LIMIT " + limit, "w0 w1")).as("LIMIT %d", limit).isEqualTo(all.subList(0, limit));
      assertThat(database.query("sql", "EXPLAIN " + sql + " LIMIT 10", Map.of("q", "w0 w1")).getExecutionPlan().orElseThrow()
          .prettyPrint(0, 2)).contains("ORDER BY").doesNotContain(" needed)");
    } finally {
      methods.getMethods().remove(RankByNumber.NAME);
    }
  }

  /**
   * What runs on every row after the fetch and leaves {@code $score} at a value of its own: the order the fetch answers in is not the
   * order of the {@code $score} the statement reads, so the sort must stay.
   */
  private void assertLimitKeepsTheOrderOf(final String projection, final String let) {
    for (final String filter : new String[] { "", " AND n % 2 = 0", " AND n % 100 <> 0" }) {
      final String sql = "SELECT @rid AS rid, " + projection + "$score AS score, n FROM Doc " + let
          + " WHERE SEARCH_INDEX('Doc[body]', :q) = true" + filter + " ORDER BY $score DESC";
      final String what = projection + let + filter;
      final List<Row> all = rows(sql, "w0 w1");
      assertThat(all).as(what).isNotEmpty();
      for (final int limit : new int[] { 1, 3, 10, 50 })
        assertThat(rows(sql + " LIMIT " + limit, "w0 w1")).as("%s LIMIT %d", what, limit)
            .isEqualTo(all.subList(0, Math.min(limit, all.size())));
    }
  }

  @Test
  void aLetThatScoresKeepsTheSortItsScoreNeeds() {
    createCorpus(new Random(21), 4, 1500, "mixed");
    // a search nested in a call, evaluated per record, and the variable assigned outright whatever the expression
    assertLimitKeepsTheOrderOf("", "LET $other = ifnull(SEARCH_INDEX('Doc[body]', 'w2 w5'), n)");
    assertLimitKeepsTheOrderOf("", "LET $score = n");
    assertLimitKeepsTheOrderOf("", "LET score = n");
  }

  @Test
  void aProjectionThatScoresKeepsTheSortItsScoreNeeds() {
    createCorpus(new Random(22), 4, 1500, "mixed");
    // a projection item that runs a search sets $score before the item that reads it
    assertLimitKeepsTheOrderOf("ifnull(SEARCH_INDEX('Doc[body]', 'w2 w5'), false) AS hit, ", "");
    assertLimitKeepsTheOrderOf("SEARCH_FIELDS(['body'], 'w2 w5') AS hit, ", "");
    // and one in an item of a nested projection, which is evaluated on every row too
    assertLimitKeepsTheOrderOf("@this:{n, ifnull(SEARCH_INDEX('Doc[body]', 'w2 w5'), false) AS hit} AS nested, ", "");
  }

  @Test
  void whatSetsNoScoreAfterTheFetchKeepsTheLimit() {
    createCorpus(new Random(26), 4, 1500, "mixed");
    // a LET of another name, a call of no consequence, a subquery (it runs in a context of its own)
    for (final String[] shape : new String[][] { //
        { "", "LET $c = n % 7" }, //
        { "ifnull(n, 0) AS m, ", "" }, //
        { "(SELECT count(*) AS c FROM Doc WHERE n = 1) AS subquery, ", "" } }) {
      final String sql = "SELECT @rid AS rid, " + shape[0] + "$score AS score, n FROM Doc " + shape[1]
          + " WHERE SEARCH_INDEX('Doc[body]', :q) = true AND n % 100 <> 0 ORDER BY $score DESC";
      assertThat(database.query("sql", "EXPLAIN " + sql + " LIMIT 10", Map.of("q", "w0 w1")).getExecutionPlan().orElseThrow()
          .prettyPrint(0, 2)).as(shape[0] + shape[1]).contains("(best 10 needed)").doesNotContain("ORDER BY");
      assertThat(rows(sql + " LIMIT 10", "w0 w1")).as(shape[0] + shape[1])
          .isEqualTo(rows(sql, "w0 w1").subList(0, 10));
    }
  }

  @Test
  void theContinuationAnswersEachRowOnceWhateverTheQueryShapeAndTheCommitsBetween() {
    createCorpus(new Random(31), 4, 1500, "mixed");
    // a phrase is no disjunction of terms: the complete search that continues the limited one reads the postings and the corpus
    // statistics again, and a commit between the two can order the rest differently than the first rows were served
    final String phrase = "\"w0 w1\"";
    final int matches = rows(SCORED, phrase).size();
    assertThat(matches).isGreaterThan(40);
    final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Doc[body]");
    final FromClause target = ((SelectStatement) ((DatabaseInternal) database).getStatementCache().get("SELECT FROM Doc"))
        .getTarget();
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final Iterator<Record> answer = new FullTextFunctionSearch(index, phrase, null).search(target, context,
        new IndexedFunctionPushdown(10, null, IndexedFunctionPushdown.Order.FUNCTION, true)).iterator();
    final List<RID> pulled = new ArrayList<>();
    for (int i = 0; i < 10; i++)
      pulled.add(answer.next().getIdentity());

    database.transaction(() -> {
      for (int i = 0; i < 3000; i++)
        database.newDocument("Doc").set("n", 100000 + i).set("body", "filler ".repeat(120)).save();
    });
    while (answer.hasNext())
      pulled.add(answer.next().getIdentity());

    // every match once: none repeated and none dropped, whatever order the corpus the commit left ranks the rest in
    assertThat(pulled).doesNotHaveDuplicates().hasSize(matches);
  }

  @Test
  void theContinuationScoresWithTheStatisticsOfTheLimitedSearch() {
    createCorpus(new Random(23), 4, 1500, "mixed");
    final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Doc[body]");
    final WorkGuard guard = WorkGuard.forCommandDeadline(null);
    final String query = "w1 w3 w7";
    final Map<RID, Float> complete = FullTextSearch.search(index, query, -1, guard, null, null);

    final FullTextPostingsReuse reuse = new FullTextPostingsReuse();
    FullTextSearch.search(index, query, 50, guard, null, null, reuse);
    // a commit between the limited search and its continuation moves the corpus statistics (the document count, the average
    // length) the scores depend on: many long documents, none of them a match
    database.transaction(() -> {
      for (int i = 0; i < 400; i++)
        database.newDocument("Doc").set("n", 100000 + i).set("body", "filler ".repeat(120)).save();
    });
    final long reused = FullTextPostingsReuse.getReusedReadsForTesting();
    final Map<RID, Float> continued = FullTextSearch.search(index, query, -1, guard, null, null, reuse);
    assertThat(FullTextPostingsReuse.getReusedReadsForTesting() - reused).isEqualTo(1L);
    // the postings of the limited search, the statistics of the limited search: the order the continuation goes on in is the
    // one the first rows were served in
    assertThat(continued).isEqualTo(complete);
  }

  @Test
  void onlyAFilteredLimitedSearchKeepsItsPostingsForTheContinuation() {
    createCorpus(new Random(29), 4, 1500, "mixed");
    final List<RID> all = rows(SCORED + " ORDER BY $score DESC", "w1 w3").stream().map(Row::rid).toList();
    final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Doc[body]");
    final FromClause target = ((SelectStatement) ((DatabaseInternal) database).getStatementCache().get("SELECT FROM Doc"))
        .getTarget();

    for (final boolean filtered : new boolean[] { false, true }) {
      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase(database);
      final long searches = FullTextFunctionSearch.getCompleteSearchesForTesting();
      final long reused = FullTextPostingsReuse.getReusedReadsForTesting();
      final Iterator<Record> answer = new FullTextFunctionSearch(index, "w1 w3", null).search(target, context,
          new IndexedFunctionPushdown(5, null, IndexedFunctionPushdown.Order.FUNCTION, filtered)).iterator();
      // the plan pulls past the limit when a filter rejected rows: the answer goes on, in the same order, from the complete search
      final List<RID> pulled = new ArrayList<>();
      while (pulled.size() < 8 && answer.hasNext())
        pulled.add(answer.next().getIdentity());
      assertThat(pulled).as("filtered=%s", filtered).isEqualTo(all.subList(0, 8));
      assertThat(FullTextFunctionSearch.getCompleteSearchesForTesting() - searches).isEqualTo(1L);
      // the postings of the limited search are kept only when a filter follows the fetch, which is what asks for the continuation
      assertThat(FullTextPostingsReuse.getReusedReadsForTesting() - reused).as("filtered=%s", filtered)
          .isEqualTo(filtered ? 1L : 0L);
    }
  }

  @Test
  void aWriteBetweenTwoStatementsOfAScriptIsSeen() {
    createCorpus(new Random(17), 4, 1200, "mixed");
    // the limited search of the first statement reads the postings; the second statement must read the committed insert
    final String search = "SELECT n FROM Doc WHERE SEARCH_INDEX('Doc[body]', 'w1') = true";
    final long before = database.query("sql", "SELECT count(*) AS c FROM (" + search + ")").next().<Number>getProperty("c")
        .longValue();
    try (final ResultSet rs = database.command("sqlscript", search + " ORDER BY $score DESC LIMIT 1;"
        + "BEGIN; INSERT INTO Doc SET n = 100000, body = 'w1 w1'; COMMIT;" + "SELECT count(*) AS c FROM (" + search + ");")) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(before + 1);
    }
    try (final ResultSet rs = database.command("sqlscript", search + " ORDER BY $score DESC LIMIT 1;"
        + "BEGIN; INSERT INTO Doc SET n = 100001, body = 'w1 w1 w1'; COMMIT;" + search
        + " AND n >= 100000 ORDER BY $score DESC LIMIT 5;")) {
      final List<Integer> found = new ArrayList<>();
      while (rs.hasNext())
        found.add(rs.next().<Number>getProperty("n").intValue());
      assertThat(found).containsExactlyInAnyOrder(100000, 100001);
    }
  }

  private int check(final Random rnd, final String stage) {
    int checks = 0;
    for (int q = 0; q < 12; q++) {
      final StringBuilder query = new StringBuilder();
      final int terms = 1 + rnd.nextInt(5);
      for (int t = 0; t < terms; t++)
        query.append(t == 0 ? "" : " ").append("w").append(skewed(rnd));
      // the complete ranking, which no limit reaches: once per query, every combination below filters and cuts it in Java
      final List<Row> all = rows(SCORED + " ORDER BY $score DESC", query.toString());
      for (final Map.Entry<String, IntPredicate> filter : FILTERS.entrySet())
        for (final int limit : new int[] { 1, 10, 50, 333 })
          for (final int skip : new int[] { 0, 7 })
            for (final boolean ordered : new boolean[] { true, false }) {
              final String sql = SCORED + " AND " + filter.getKey() + (ordered ? " ORDER BY $score DESC" : "") + (skip > 0 ?
                  " SKIP " + skip :
                  "") + " LIMIT " + limit;
              assertThat(rows(sql, query.toString())).as("%s: %s with q='%s'", stage, sql, query)
                  .isEqualTo(filteredAndCut(all, filter.getValue(), skip, limit));
              ++checks;
            }
    }
    return checks;
  }

  /** The complete ranking of a query, filtered and cut in Java. */
  private List<Row> expected(final String query, final IntPredicate filter, final int skip, final int limit) {
    return filteredAndCut(rows(SCORED + " ORDER BY $score DESC", query), filter, skip, limit);
  }

  private static List<Row> filteredAndCut(final List<Row> all, final IntPredicate filter, final int skip, final int limit) {
    final List<Row> kept = new ArrayList<>();
    for (final Row r : all)
      if (filter.test(r.n))
        kept.add(r);
    return kept.subList(Math.min(skip, kept.size()), Math.min(skip + limit, kept.size()));
  }

  private List<Row> rows(final String sql, final String query) {
    final List<Row> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql, Map.of("q", query))) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        rows.add(new Row(r.getProperty("rid"), ((Number) r.getProperty("score")).floatValue(), r.<Number>getProperty("n").intValue()));
      }
    }
    return rows;
  }

  private void createCorpus(final Random rnd, final int buckets, final int docs, final String shape) {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Doc BUCKETS " + buckets);
      database.command("sql", "CREATE PROPERTY Doc.body STRING");
      database.command("sql", "CREATE PROPERTY Doc.n INTEGER");
      database.command("sql", "CREATE INDEX ON Doc (body) FULL_TEXT METADATA {\"similarity\": \"BM25\"}");
    });
    database.transaction(() -> {
      for (int n = 0; n < docs; n++)
        database.newDocument("Doc").set("n", n).set("body", body(rnd, docs, n, shape)).save();
    });
  }

  private final List<String> templates = new ArrayList<>();

  /** Short bodies for small n, so the best matches of a query are the ones {@code n >= 1500} rejects. */
  private String body(final Random rnd, final int docs, final int n, final String shape) {
    if (shape.equals("ties")) {
      if (templates.size() < 5 || rnd.nextInt(25) == 0)
        templates.add(body(rnd, docs, rnd.nextInt(docs), "mixed"));
      return templates.get(rnd.nextInt(templates.size()));
    }
    final int words = 2 + n * 40 / docs + rnd.nextInt(4);
    final StringBuilder sb = new StringBuilder();
    for (int w = 0; w < words; w++)
      sb.append(w == 0 ? "" : " ").append("w").append(skewed(rnd));
    return sb.toString();
  }

  private static int skewed(final Random rnd) {
    return (int) Math.floor(Math.pow(rnd.nextDouble(), 2.5) * 60);
  }

  /*
   * Issue #11683: {@code SEARCH_INDEX} evaluated on the rows of a small target, such as a list of RIDs, computed every match of
   * the query in the whole type on the first row, so that the next rows could be read from it. Each row is now scored from its own
   * record, with the analyzer of the index and the statistics the complete search uses, and gets exactly the match and the score
   * the complete search gives it.
   */
  private static final String[] WORDS      = { "alpha", "beta", "gamma", "delta", "epsilon", "zeta" };

  // how often each word is drawn: alpha in most documents, zeta in about a quarter
  private static final int[]    WEIGHTS    = { 30, 16, 12, 8, 6, 3 };

  private static final int      DOCUMENTS  = 4_000;

  private static final int      SAMPLE     = 16;

  private static final String[] ISSUE_WORDS = { "capital", "loan", "risk", "liquidity", "basel", "credit", "deposit", "rate",
      "policy", "audit", "report", "fee" };

  /** Queries every row of which is decided on its record. */
  private static final List<String> PER_RECORD = List.of(//
      "alpha", "zeta", "alpha beta", "alpha beta gamma delta", "zeta epsilon delta gamma beta alpha", "+alpha +beta",
      "+alpha -gamma", "+zeta -alpha", "alpha^3 beta gamma^0.5", "+delta (alpha zeta)",
      "alpha (+beta -zeta)", "alpha missingword", "content:alpha zeta",
      // a MUST_NOT clause beside SHOULD clauses excludes from its own group only (issue #12474)
      "alpha -beta", "(zeta -beta) delta", "zeta -(beta -gamma)");

  /**
   * Queries the record alone does not decide: the complete search answers them, as before. A phrase of several terms needs the
   * positions of its terms, which the keys of the record's postings do not hold (issue #12165).
   */
  private static final List<String> COMPLETE = List.of("alph*", "zet?", "-alpha", "+alpha +(-beta)", "alpah~", "missingword",
      "\"alpha beta\"", "\"beta zeta\"");

  // Regression: #11683
  @ParameterizedTest
  @ValueSource(ints = { 1, 4 })
  void aRidListTargetGetsTheMatchesAndScoresOfTheCompleteSearch(final int buckets) {
    createCorpusSmallTarget("Doc", buckets, false);
    final List<RID> sample = sample("Doc");

    for (final String query : PER_RECORD) {
      final Map<RID, Float> complete = completeAnswer("SEARCH_INDEX('Doc[content]', :q)", "Doc", query);
      final long before = FullTextFunctionSearch.getCompleteSearchesForTesting();
      final Map<RID, Float> rows = targetAnswer("SEARCH_INDEX('Doc[content]', :q)", sample, query);
      assertThat(FullTextFunctionSearch.getCompleteSearchesForTesting()).as(query).isEqualTo(before);
      assertThat(rows).as(query).isEqualTo(restrictedTo(complete, sample));
    }
    // at least one of the sampled rows matches and one does not, for the common and the rare term alike
    assertThat(targetAnswer("SEARCH_INDEX('Doc[content]', :q)", sample, "zeta")).isNotEmpty().hasSizeLessThan(SAMPLE);

    for (final String query : COMPLETE) {
      final Map<RID, Float> complete = completeAnswer("SEARCH_INDEX('Doc[content]', :q)", "Doc", query);
      final long before = FullTextFunctionSearch.getCompleteSearchesForTesting();
      final Map<RID, Float> rows = targetAnswer("SEARCH_INDEX('Doc[content]', :q)", sample, query);
      assertThat(FullTextFunctionSearch.getCompleteSearchesForTesting()).as(query).isEqualTo(before + 1);
      assertThat(rows).as(query).isEqualTo(restrictedTo(complete, sample));
    }
  }

  // Regression: #11683
  @ParameterizedTest
  @ValueSource(ints = { 1, 4 })
  void aMultiPropertyIndexAndSearchFieldsScoreTheRowsAsTheCompleteSearch(final int buckets) {
    createCorpusSmallTarget("Art", buckets, true);
    final List<RID> sample = sample("Art");

    for (final String query : List.of("alpha", "title:alpha", "title:alpha body:beta gamma", "body:alpha",
        "+title:beta -body:gamma", "zeta title:zeta^2 body:delta")) {
      final Map<RID, Float> complete = completeAnswer("SEARCH_INDEX('Art[title,body]', :q)", "Art", query);
      final long before = FullTextFunctionSearch.getCompleteSearchesForTesting();
      assertThat(targetAnswer("SEARCH_INDEX('Art[title,body]', :q)", sample, query)).as(query)
          .isEqualTo(restrictedTo(complete, sample));
      assertThat(FullTextFunctionSearch.getCompleteSearchesForTesting()).as(query).isEqualTo(before);
    }

    for (final String fields : List.of("['title']", "['body']", "['title', 'body']")) {
      for (final String query : List.of("alpha beta", "gamma delta", "+gamma -alpha")) {
        final String condition = "SEARCH_FIELDS(" + fields + ", :q)";
        final Map<RID, Float> complete = completeAnswer(condition, "Art", query);
        final long before = FullTextFunctionSearch.getCompleteSearchesForTesting();
        assertThat(targetAnswer(condition, sample, query)).as(fields + " " + query).isEqualTo(restrictedTo(complete, sample));
        assertThat(FullTextFunctionSearch.getCompleteSearchesForTesting()).as(fields + " " + query).isEqualTo(before);
      }
    }
  }

  // Regression: #11683
  /** Every record of the type, scored on its own, against the complete search: the same matches, and scores equal to the bit. */
  @ParameterizedTest
  @ValueSource(ints = { 1, 4 })
  void everyRecordScoredOnItsOwnEqualsTheCompleteSearch(final int buckets) {
    createCorpusSmallTarget("Doc", buckets, false);
    createCorpusSmallTarget("Art", buckets, true);
    final TypeIndex content = (TypeIndex) database.getSchema().getIndexByName("Doc[content]");
    final TypeIndex titleAndBody = (TypeIndex) database.getSchema().getIndexByName("Art[title,body]");
    final List<Document> docs = documents("Doc");
    final List<Document> arts = documents("Art");

    for (final String query : PER_RECORD)
      assertScoredOnItsOwn(content, query, null, docs);
    for (final String query : List.of("alpha", "title:alpha", "title:alpha body:beta gamma", "body:alpha",
        "+title:beta -body:gamma", "zeta title:zeta^2 body:delta", "zeta epsilon delta gamma beta alpha"))
      assertScoredOnItsOwn(titleAndBody, query, null, arts);
    for (final List<String> fields : List.of(List.of("title"), List.of("body"), List.of("title", "body")))
      for (final String query : List.of("alpha beta", "zeta", "+gamma -alpha", "beta zeta delta^2"))
        assertScoredOnItsOwn(titleAndBody, query, fields, arts);

    for (final String query : List.of("alph*", "zet?", "-alpha", "+alpha +(-beta)", "alpah~", "/al.*/", "\"alpha beta\""))
      assertThat(FullTextRecordScorer.prepare(content, query, null, WorkGuard.forCommandDeadline(null))).as(query).isNull();
  }

  private static void assertScoredOnItsOwn(final TypeIndex index, final String query, final List<String> fields,
      final List<Document> documents) {
    final WorkGuard guard = WorkGuard.forCommandDeadline(null);
    final Map<RID, Float> complete = FullTextSearch.search(index, query, -1, guard, fields, null);
    final FullTextRecordScorer scorer = FullTextRecordScorer.prepare(index, query, fields, guard);
    assertThat(scorer).as(query).isNotNull();
    final Map<RID, Float> own = new HashMap<>();
    final long[] analyzed = new long[1];
    for (final Document document : documents) {
      assertThat(scorer.covers(document.getIdentity())).isTrue();
      final float score = scorer.score(document, analyzed);
      assertThat(score).as(query).isNotNaN();
      if (score != FullTextRecordScorer.NO_MATCH)
        own.put(document.getIdentity(), score);
    }
    assertThat(complete).as(query).isNotEmpty();
    assertThat(own).as(fields + " " + query).isEqualTo(complete);
  }

  private List<Document> documents(final String type) {
    final List<Document> documents = new ArrayList<>();
    database.iterateType(type, true).forEachRemaining(record -> documents.add(record.asDocument()));
    return documents;
  }

  // Regression: #11683
  /**
   * The shape of the issue: 100 RIDs ranked by BM25 for a term most of the type holds. No row needs the complete search; a target
   * as large as the type still gets it, once, and the same answer.
   */
  @Test
  void aSmallTargetDoesNotComputeEveryMatchOfTheType() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Chunk BUCKETS 8");
      database.command("sql", "CREATE PROPERTY Chunk.text STRING");
      database.command("sql", "CREATE INDEX ON Chunk (text) FULL_TEXT");
      final Random random = new Random(11683);
      for (int i = 0; i < 10_000; i++) {
        final StringBuilder text = new StringBuilder();
        for (int w = 0; w < 12; w++)
          text.append(ISSUE_WORDS[random.nextInt(ISSUE_WORDS.length)]).append(' ');
        database.newDocument("Chunk").set("text", text.toString()).save();
      }
    });
    final List<RID> all = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT @rid AS rid FROM Chunk")) {
      rs.stream().forEach(r -> all.add(r.getProperty("rid")));
    }
    final List<RID> first100 = all.subList(0, 100);
    final String condition = "SEARCH_INDEX('Chunk[text]', :q)";
    final Map<RID, Float> complete = completeAnswer(condition, "Chunk", "capital");

    long before = FullTextFunctionSearch.getCompleteSearchesForTesting();
    final List<Result> ranked = new ArrayList<>();
    try (final ResultSet rs = database.query("sql",
        "SELECT @rid AS rid, $score AS score FROM " + ridList(first100) + " WHERE " + condition
            + " = true ORDER BY $score DESC LIMIT 10", Map.of("q", "capital"))) {
      rs.stream().forEach(ranked::add);
    }
    assertThat(FullTextFunctionSearch.getCompleteSearchesForTesting()).isEqualTo(before);
    assertThat(ranked).hasSize(10);
    for (final Result row : ranked)
      assertThat(row.<Float>getProperty("score")).isEqualTo(complete.get(row.<RID>getProperty("rid")));

    // every chunk as the target: past a quarter of the term's postings the complete search answers the remaining rows
    before = FullTextFunctionSearch.getCompleteSearchesForTesting();
    assertThat(targetAnswer(condition, all, "capital")).isEqualTo(complete);
    assertThat(FullTextFunctionSearch.getCompleteSearchesForTesting()).isEqualTo(before + 1);
  }

  // Regression: #11683
  /** A transaction's own changes to the index are part of what the index answers inside it: the complete search answers. */
  @Test
  void pendingChangesToTheIndexAreLeftToTheCompleteSearch() {
    createCorpusSmallTarget("Doc", 4, false);
    final List<RID> sample = sample("Doc");
    database.begin();
    try {
      sample.getFirst().asDocument().modify().set("content", "zeta zeta alpha").save();
      final Map<RID, Float> complete = completeAnswer("SEARCH_INDEX('Doc[content]', :q)", "Doc", "zeta alpha");
      final long before = FullTextFunctionSearch.getCompleteSearchesForTesting();
      final Map<RID, Float> rows = targetAnswer("SEARCH_INDEX('Doc[content]', :q)", sample, "zeta alpha");
      assertThat(FullTextFunctionSearch.getCompleteSearchesForTesting()).isEqualTo(before + 1);
      assertThat(rows).isEqualTo(restrictedTo(complete, sample)).containsKey(sample.getFirst());
    } finally {
      database.rollback();
    }
  }

  // Regression: #11683
  /** A CLASSIC index has no per-bucket statistics to score a record from: the complete search answers, with the same result. */
  @Test
  void aClassicIndexIsLeftToTheCompleteSearch() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Old BUCKETS 2");
      database.command("sql", "CREATE PROPERTY Old.content STRING");
      database.command("sql", "CREATE INDEX ON Old (content) FULL_TEXT METADATA {\"similarity\": \"CLASSIC\"}");
      final Random random = new Random(11683);
      for (int i = 0; i < 500; i++)
        database.newDocument("Old").set("content", text(random, 1 + random.nextInt(30))).save();
    });
    final List<RID> sample = sample("Old");
    final String condition = "SEARCH_INDEX('Old[content]', :q)";
    final Map<RID, Float> complete = completeAnswer(condition, "Old", "alpha beta");
    final long before = FullTextFunctionSearch.getCompleteSearchesForTesting();
    final Map<RID, Float> rows = targetAnswer(condition, sample, "alpha beta");
    assertThat(FullTextFunctionSearch.getCompleteSearchesForTesting()).isEqualTo(before + 1);
    assertThat(rows).isNotEmpty().isEqualTo(restrictedTo(complete, sample));
  }

  // Regression: #11683
  /** A property indexed BY ITEM is scored from its items' postings: the complete search answers, with the same result. */
  @Test
  void aByItemPropertyIsLeftToTheCompleteSearch() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Tagged BUCKETS 2");
      database.command("sql", "CREATE PROPERTY Tagged.tags LIST OF STRING");
      database.command("sql", "CREATE INDEX Tagged_ft ON Tagged (tags BY ITEM) FULL_TEXT");
      final Random random = new Random(11684);
      for (int i = 0; i < 500; i++)
        database.newDocument("Tagged")
            .set("tags", List.of(text(random, 1 + random.nextInt(5)), text(random, 1 + random.nextInt(5)))).save();
    });
    final List<RID> sample = sample("Tagged");
    final String condition = "SEARCH_INDEX('Tagged_ft', :q)";
    final Map<RID, Float> complete = completeAnswer(condition, "Tagged", "alpha beta");
    final long before = FullTextFunctionSearch.getCompleteSearchesForTesting();
    final Map<RID, Float> rows = targetAnswer(condition, sample, "alpha beta");
    assertThat(FullTextFunctionSearch.getCompleteSearchesForTesting()).isEqualTo(before + 1);
    assertThat(rows).isNotEmpty().isEqualTo(restrictedTo(complete, sample));
  }

  // Regression: #11683
  /** A deleted record and a record of a type the index does not cover are rows of the target that never match. */
  @Test
  void aDeletedRecordAndARecordOfAnotherTypeInTheTarget() {
    createCorpusSmallTarget("Doc", 4, false);
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Other");
      database.command("sql", "CREATE PROPERTY Other.content STRING");
    });
    final List<RID> sample = sample("Doc");
    final List<RID> target = new ArrayList<>(sample);
    final RID deleted = sample.get(3);
    database.transaction(() -> deleted.asDocument().delete());
    final RID[] other = new RID[1];
    database.transaction(() -> {
      final var document = database.newDocument("Other").set("content", "alpha beta zeta");
      document.save();
      other[0] = document.getIdentity();
    });
    target.add(other[0]);

    for (final String query : List.of("alpha", "zeta", "alpha beta", "+alpha -gamma")) {
      final Map<RID, Float> complete = completeAnswer("SEARCH_INDEX('Doc[content]', :q)", "Doc", query);
      final Map<RID, Float> rows = targetAnswer("SEARCH_INDEX('Doc[content]', :q)", target, query);
      assertThat(rows).as(query).isEqualTo(restrictedTo(complete, target)).doesNotContainKeys(deleted, other[0]);
    }
  }

  // Regression: #11683
  /**
   * A record of the target that a concurrent commit deletes after the target fetched it and before its row is scored: the row
   * holds a record not loaded yet, which can no longer be read, and the complete search answers for it instead of the read
   * failing the statement.
   */
  @Test
  void aTargetRecordDeletedConcurrentlyBeforeItsScoreIsLeftToTheCompleteSearch() {
    createCorpusSmallTarget("Doc", 4, false);
    final List<RID> sample = sample("Doc");
    final RID deleted = sample.get(3);
    final AtomicReference<Throwable> writerFailure = new AtomicReference<>();
    final String function = "deleteConcurrently11683";
    final SQLQueryEngine sql = (SQLQueryEngine) database.getQueryEngine("sql");
    sql.getFunctionFactory().register(new SQLFunctionAbstract(function) {
      @Override
      public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
          final CommandContext context) {
        if (deleted.equals(params[0])) {
          final Thread writer = new Thread(() -> {
            try {
              database.transaction(() -> deleted.asDocument().delete());
            } catch (final Throwable e) {
              writerFailure.set(e);
            }
          });
          writer.start();
          try {
            writer.join();
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
          }
        }
        return true;
      }

      @Override
      public String getSyntax() {
        return function + "(<rid>)";
      }
    });
    try {
      final Map<RID, Float> rows = targetAnswer(function + "(@rid) = true AND SEARCH_INDEX('Doc[content]', :q)", sample, "alpha");
      assertThat(writerFailure.get()).isNull();
      assertThat(database.existsRecord(deleted)).isFalse();
      final Map<RID, Float> complete = completeAnswer("SEARCH_INDEX('Doc[content]', :q)", "Doc", "alpha");
      // The matches, not the scores: the rows scored before the delete used the statistics of the corpus that still held the
      // deleted record, the complete search computed after it does not
      assertThat(rows.keySet()).isEqualTo(restrictedTo(complete, sample).keySet()).doesNotContain(deleted).isNotEmpty();
    } finally {
      sql.getFunctionFactory().unregister(function);
    }
  }

  private void createCorpusSmallTarget(final String type, final int buckets, final boolean twoProperties) {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE " + type + " BUCKETS " + buckets);
      if (twoProperties) {
        database.command("sql", "CREATE PROPERTY " + type + ".title STRING");
        database.command("sql", "CREATE PROPERTY " + type + ".body STRING");
        database.command("sql", "CREATE INDEX ON " + type + " (title, body) FULL_TEXT");
      } else {
        database.command("sql", "CREATE PROPERTY " + type + ".content STRING");
        database.command("sql", "CREATE INDEX ON " + type + " (content) FULL_TEXT");
      }
      final Random random = new Random(buckets * 31L + (twoProperties ? 7 : 0));
      for (int i = 0; i < DOCUMENTS; i++) {
        // lengths from 1 to 30 tokens and repeated words, so term frequencies and document lengths vary
        if (twoProperties)
          database.newDocument(type).set("title", text(random, 1 + random.nextInt(12))).set("body", text(random, 1 + random.nextInt(30)))
              .save();
        else
          database.newDocument(type).set("content", text(random, 1 + random.nextInt(30))).save();
      }
    });
  }

  private static String text(final Random random, final int length) {
    int total = 0;
    for (final int weight : WEIGHTS)
      total += weight;
    final StringBuilder text = new StringBuilder();
    for (int i = 0; i < length; i++) {
      int draw = random.nextInt(total);
      int word = 0;
      while (draw >= WEIGHTS[word])
        draw -= WEIGHTS[word++];
      text.append(WORDS[word]).append(' ');
    }
    return text.toString();
  }

  /** Records spread over the whole type and every bucket of it. */
  private List<RID> sample(final String type) {
    final List<RID> all = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT @rid AS rid FROM " + type)) {
      rs.stream().forEach(r -> all.add(r.getProperty("rid")));
    }
    final List<RID> sample = new ArrayList<>(SAMPLE);
    for (int i = 0; i < SAMPLE; i++)
      sample.add(all.get(i * all.size() / SAMPLE + i));
    return sample;
  }

  /** The indexed fetch over the type: every match with the score the complete search gives it. */
  private Map<RID, Float> completeAnswer(final String condition, final String type, final String query) {
    return answer("SELECT @rid AS rid, $score AS score FROM " + type + " WHERE " + condition + " = true", query);
  }

  /** The condition evaluated on each row of a RID list. */
  private Map<RID, Float> targetAnswer(final String condition, final List<RID> rids, final String query) {
    return answer("SELECT @rid AS rid, $score AS score FROM " + ridList(rids) + " WHERE " + condition + " = true", query);
  }

  private Map<RID, Float> answer(final String sql, final String query) {
    final Map<RID, Float> scores = new HashMap<>();
    try (final ResultSet rs = database.query("sql", sql, Map.of("q", query))) {
      rs.stream().forEach(r -> scores.put(r.getProperty("rid"), r.getProperty("score")));
    }
    return scores;
  }

  private static String ridList(final List<RID> rids) {
    final StringBuilder list = new StringBuilder("[");
    for (final RID rid : rids) {
      if (list.length() > 1)
        list.append(", ");
      list.append(rid);
    }
    return list.append(']').toString();
  }

  private static Map<RID, Float> restrictedTo(final Map<RID, Float> complete, final List<RID> rids) {
    final Map<RID, Float> restricted = new HashMap<>();
    for (final RID rid : rids)
      if (complete.containsKey(rid))
        restricted.put(rid, complete.get(rid));
    return restricted;
  }
}
