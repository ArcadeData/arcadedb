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
package com.arcadedb.function.sql.text;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Identifiable;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.IndexableSQLFunction;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13423: a SEARCH_INDEX / SEARCH_FIELDS whose query is read from the record ({@code term}, a property) was planned as an
 * indexed fetch, which resolves the query with no record, gets null and answers no rows. Such a call is a different search for
 * each record, so it is evaluated per record; a query that is not read from the record keeps the indexed fetch.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SearchQueryReadFromRecordTest extends TestHelper {
  private static final String INDEXED_FETCH = "FETCH FROM INDEXED FUNCTION";

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE P");
    database.command("sql", "CREATE PROPERTY P.name STRING");
    database.command("sql", "CREATE INDEX ON P (name) FULL_TEXT");
    database.command("sql", "CREATE VERTEX TYPE Q");
    database.transaction(() -> {
      // the term of the first and the third record is a word of their own name, the term of the second is not
      database.command("sql", "INSERT INTO P SET name = 'a b', term = 'a'");
      database.command("sql", "INSERT INTO P SET name = 'c d', term = 'a'");
      database.command("sql", "INSERT INTO P SET name = 'x y', term = 'y'");
      database.command("sql", "INSERT INTO Q SET term = 'a'");
      database.command("sql", "INSERT INTO Q SET term = 'zzz'");
    });
  }

  // Regression: #13423
  @Test
  void aQueryReadFromTheRecordIsSearchedPerRecord() {
    for (final String call : new String[] { "SEARCH_INDEX('P[name]', term)", "SEARCH_FIELDS(['name'], term)" }) {
      final String sql = "SELECT name FROM P WHERE " + call + " = true ORDER BY name";
      assertThat(names(sql, Map.of())).as(sql).containsExactly("a b", "x y");
      assertThat(plan(sql, Map.of())).as(sql).doesNotContain(INDEXED_FETCH);
    }
  }

  // Regression: #13423
  @Test
  void aQueryBuiltFromTheRecordNeverSearchesWhatItsMissingRecordResolvesTo() {
    // with no record `term` is null, and ifnull() turns it into the word of the second record: the plan must not search for it
    for (final String call : new String[] { "SEARCH_INDEX('P[name]', ifnull(term, 'c'))",
        "SEARCH_FIELDS(['name'], ifnull(term, 'c'))", "SEARCH_INDEX('P[name]', term + '')" }) {
      final String sql = "SELECT name FROM P WHERE " + call + " = true ORDER BY name";
      assertThat(names(sql, Map.of())).as(sql).containsExactly("a b", "x y");
      assertThat(plan(sql, Map.of())).as(sql).doesNotContain(INDEXED_FETCH);
    }

    // a method on a null receiver answers its argument, read from each record
    final Map<String, Object> nullReceiver = new HashMap<>();
    nullReceiver.put("p", null);
    final String sql = "SELECT name FROM P WHERE SEARCH_INDEX('P[name]', :p.ifnull(term)) = true ORDER BY name";
    assertThat(names(sql, nullReceiver)).containsExactly("a b", "x y");
    assertThat(plan(sql, nullReceiver)).doesNotContain(INDEXED_FETCH);
  }

  // Regression: #13423
  @Test
  void aQueryNotReadFromTheRecordKeepsTheIndexedFetch() {
    for (final String call : new String[] { "SEARCH_INDEX('P[name]', 'a')", "SEARCH_FIELDS(['name'], 'a')",
        "SEARCH_INDEX('P[name]', :q)", "SEARCH_FIELDS(['name'], :q)", "SEARCH_INDEX('P[name]', 'a' + '')" }) {
      final String sql = "SELECT name FROM P WHERE " + call + " = true ORDER BY name";
      assertThat(names(sql, Map.of("q", "a"))).as(sql).containsExactly("a b");
      assertThat(plan(sql, Map.of("q", "a"))).as(sql).contains(INDEXED_FETCH);
    }

    // a null parameter is no text to search: no rows, as before, through the index
    final Map<String, Object> nullQuery = new HashMap<>();
    nullQuery.put("q", null);
    final String sql = "SELECT name FROM P WHERE SEARCH_INDEX('P[name]', :q) = true";
    assertThat(names(sql, nullQuery)).isEmpty();
    assertThat(plan(sql, nullQuery)).contains(INDEXED_FETCH);
  }

  // Regression: #13423
  @Test
  void aQueryReadFromTheParentRowOfASubQueryIsStillAnsweredByTheIndex() {
    for (final String call : new String[] { "SEARCH_INDEX('P[name]', $parent.$current.term)",
        "SEARCH_FIELDS(['name'], $parent.$current.term)" }) {
      final String sql = "SELECT term, (SELECT name FROM P WHERE " + call + " = true) AS hits FROM Q ORDER BY term";
      final List<Result> rows = rows(sql, Map.of());
      assertThat(rows).as(sql).hasSize(2);
      assertThat(rows.get(0).<List<Object>>getProperty("hits")).as(sql).hasSize(1);
      assertThat(rows.get(1).<List<Object>>getProperty("hits")).as(sql).isEmpty();
    }
  }

  // Regression: #13423
  @Test
  void aQueryReadFromTheRecordInASubQueryIsNotReadFromTheRowOfTheEnclosingStatement() {
    // while a sub-query is planned the row of the enclosing statement is $current, which a function or a method falls back to with
    // no record: the probe must not take it for the record, or the index is searched for the term of the outer row
    for (final String call : new String[] { "SEARCH_INDEX('P[name]', ifnull(term, $parent.$current.term))",
        "SEARCH_INDEX('P[name]', ''.append(term))", "SEARCH_FIELDS(['name'], ifnull(term, 'c'))" }) {
      final String subQuery = "(SELECT name FROM P WHERE " + call + " = true ORDER BY name)";
      for (final String sql : new String[] { "SELECT term, " + subQuery + " AS hits FROM Q ORDER BY term",
          "SELECT term, $hits AS hits FROM Q LET $hits = " + subQuery + " ORDER BY term" }) {
        final List<Result> rows = rows(sql, Map.of());
        assertThat(rows).as(sql).hasSize(2);
        for (final Result row : rows) {
          final List<String> hits = new ArrayList<>();
          for (final Object hit : row.<List<Object>>getProperty("hits"))
            hits.add(((Result) hit).getProperty("name"));
          assertThat(hits).as(sql + " for " + row.getProperty("term")).containsExactly("a b", "x y");
        }
      }
    }
  }

  // Regression: #13423
  @Test
  void anIndexNameReadThroughATraversalOfTheRecordIsResolvedPerRecord() {
    database.command("sql", "CREATE VERTEX TYPE Other");
    database.command("sql", "CREATE PROPERTY Other.name STRING");
    database.command("sql", "CREATE INDEX ON Other (name) FULL_TEXT");
    database.command("sql", "CREATE EDGE TYPE E");
    database.transaction(() -> database.command("sql",
        "CREATE EDGE E FROM (SELECT FROM P WHERE name = 'a b') TO (SELECT FROM P WHERE name = 'c d')"));

    // with no record out('E') has no vertex, and ifnull() turns that into the name of the empty index of Other: the plan must not
    // search it, the record linked to a P searches the index of P
    final String sql = "SELECT name FROM P WHERE SEARCH_INDEX(ifnull(out('E')[0].@type, 'Other') + '[name]', 'a') = true";
    assertThat(names(sql, Map.of())).containsExactly("a b");
    assertThat(plan(sql, Map.of())).doesNotContain(INDEXED_FETCH);
  }

  // Regression: #13423
  @Test
  void theProbeTellsAReadOfTheRecordFromAValueKnownWhenTheStatementRuns() {
    final SQLAntlrParser parser = new SQLAntlrParser(database);
    final BasicCommandContext parent = new BasicCommandContext();
    parent.setDatabase(database);
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    context.setParent(parent);
    final Map<String, Object> params = new HashMap<>();
    params.put("q", "a");
    params.put("p", null);
    params.put("r", new ResultInternal(Map.<String, Object>of("term", "left", "left", "a", "right", "y")));
    context.setInputParameters(params);

    // a method reads its arguments from the record, not from its receiver, and even when a null receiver ends the call
    for (final String expression : new String[] { ":p.ifnull(term)", ":r.field(term)" })
      assertThat(IndexableSQLFunction.readsTheRecord(parser.parseExpression(expression), context)).as(expression).isTrue();
    for (final String expression : new String[] { ":p.ifnull('x')", ":r.field('right')" })
      assertThat(IndexableSQLFunction.readsTheRecord(parser.parseExpression(expression), context)).as(expression).isFalse();

    for (final String expression : new String[] { "term", "ifnull(term, 'c')", "term + ''", "@type", "@type + '[name]'",
        "geo.geomFromText(area)", "[term]", "out('E')", "out('E')[0].@type", "ifnull(out('E')[0].name, 'x')" })
      assertThat(IndexableSQLFunction.readsTheRecord(parser.parseExpression(expression), context)).as(expression).isTrue();

    // the row of an enclosing statement, as $current while a sub-query is planned, is not the record
    final Map<String, Object> outerRow = Map.of("term", "a", "name", "a b");
    parent.setVariable("current", new ResultInternal(outerRow));
    for (final String expression : new String[] { "ifnull(term, 'c')", "''.append(term)", "out('E')" })
      assertThat(IndexableSQLFunction.readsTheRecord(parser.parseExpression(expression), context)).as(expression).isTrue();
    assertThat(IndexableSQLFunction.readsTheRecord(parser.parseExpression("$parent.$current.term"), context)).isFalse();
    parent.setVariable("current", null);

    // the parent row of a sub-query is not set here, as it is not while a statement with no parent is planned
    for (final String expression : new String[] { "'a'", ":q", "'a' + ''", "$parent.$current.term", "$parent.$current.@type",
        "$missing", "$missing.term", "['name']" })
      assertThat(IndexableSQLFunction.readsTheRecord(parser.parseExpression(expression), context)).as(expression).isFalse();

    // the probe leaves nothing behind: the same read is null again afterwards
    assertThat(parser.parseExpression("term").execute((Identifiable) null, context)).isNull();
  }

  private List<String> names(final String sql, final Map<String, Object> params) {
    final List<String> names = new ArrayList<>();
    for (final Result row : rows(sql, params))
      names.add(row.getProperty("name"));
    return names;
  }

  private List<Result> rows(final String sql, final Map<String, Object> params) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql, params)) {
      while (rs.hasNext())
        rows.add(rs.next());
    }
    return rows;
  }

  private String plan(final String sql, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("sql", "EXPLAIN " + sql, params)) {
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }
}
