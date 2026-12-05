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
package com.arcadedb.function.polyglot;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.QueryNotIdempotentException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The body of a JavaScript function is not a statement: nothing says before it runs what it will do. A query is the call that
 * promises to only read, so a function that a query calls runs with the same promise, whatever its body asks of the database. The
 * same function called by a command is not limited.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class JavascriptFunctionUnderQueryTest extends TestHelper {

  @BeforeEach
  void createItemsAndFunctions() {
    database.getSchema().createDocumentType("Item");
    database.transaction(() -> database.newDocument("Item").set("n", 1).save());

    database.command("sql", "DEFINE FUNCTION js.countAll \"return database.query('sql', 'SELECT count(*) AS c FROM Item')"
        + ".next().getProperty('c');\" LANGUAGE js");
    database.command("sql", "DEFINE FUNCTION js.addBySql \"database.command('sql', 'INSERT INTO Item SET n = 2'); return 1;\""
        + " LANGUAGE js");
    database.command("sql", "DEFINE FUNCTION js.addByApi \"database.newDocument('Item').set('n', 3).save(); return 1;\""
        + " LANGUAGE js");
    database.command("sql", "DEFINE FUNCTION js.addInTransaction \"database.transaction(() => { database.newDocument('Item')"
        + ".set('n', 4).save(); }); return 1;\" LANGUAGE js");
    database.command("sql", "DEFINE FUNCTION js.changeFirst \"database.command('sql', 'UPDATE Item SET n = 99'); return 1;\""
        + " LANGUAGE js");
    database.command("sql", "DEFINE FUNCTION js.dropAll \"database.command('sql', 'DELETE FROM Item'); return 1;\" LANGUAGE js");
    database.command("sql", "DEFINE FUNCTION js.makeType \"database.getSchema().createDocumentType('Made'); return 1;\""
        + " LANGUAGE js");
    database.command("sql", "DEFINE FUNCTION js.viaOther \"return database.query('sql', 'SELECT `js.addBySql`() AS r')"
        + ".next().getProperty('r');\" LANGUAGE js");
    database.command("sql", "DEFINE FUNCTION js.viaCommand \"return database.command('sql', 'SELECT `js.addBySql`() AS r')"
        + ".next().getProperty('r');\" LANGUAGE js");
    database.command("sql", "DEFINE FUNCTION js.caught \"try { database.command('sql', 'INSERT INTO Item SET n = 5'); } catch (e) {"
        + " return 'refused'; } return 'written';\" LANGUAGE js");
    // The one that answers a number: a function written in SQL that calls the one above through the query it runs
    database.command("sql", "DEFINE FUNCTION sqlside.viaJs \"SELECT `js.addBySql`() AS r\" LANGUAGE sql");
  }

  private long items() {
    return database.countType("Item", true);
  }

  private void readFirstRow(final String statement) {
    try (final ResultSet rs = database.query("sql", statement)) {
      while (rs.hasNext())
        rs.next();
    }
  }

  @Test
  void aFunctionThatOnlyReadsStillAnswersAQuery() {
    try (final ResultSet rs = database.query("sql", "SELECT `js.countAll`() AS r")) {
      assertThat(rs.next().<Number>getProperty("r").longValue()).isEqualTo(1L);
    }
  }

  @Test
  void aFunctionThatInsertsIsRefusedUnderAQuery() {
    assertThatThrownBy(() -> readFirstRow("SELECT `js.addBySql`() AS r")).hasMessageContaining("only reads");
    assertThatThrownBy(() -> readFirstRow("SELECT `js.addByApi`() AS r")).hasMessageContaining("only reads");
    assertThatThrownBy(() -> readFirstRow("SELECT `js.addInTransaction`() AS r")).hasMessageContaining("only reads");
    assertThat(items()).isEqualTo(1);
  }

  @Test
  void aFunctionThatUpdatesOrDeletesIsRefusedUnderAQuery() {
    assertThatThrownBy(() -> readFirstRow("SELECT `js.changeFirst`() AS r")).hasMessageContaining("only reads");
    assertThatThrownBy(() -> readFirstRow("SELECT `js.dropAll`() AS r")).hasMessageContaining("only reads");
    assertThat(items()).isEqualTo(1);
    try (final ResultSet rs = database.query("sql", "SELECT n FROM Item")) {
      assertThat(rs.next().<Number>getProperty("n").intValue()).isEqualTo(1);
    }
  }

  @Test
  void aFunctionThatChangesTheSchemaIsRefusedUnderAQuery() {
    assertThatThrownBy(() -> readFirstRow("SELECT `js.makeType`() AS r")).hasMessageContaining("only reads");
    assertThat(database.getSchema().existsType("Made")).isFalse();
  }

  @Test
  void theRefusalIsAlsoRaisedInTheTransactionTheRouteOpened() {
    // The routes that answer a query run it inside a transaction of their own
    database.begin();
    try {
      assertThatThrownBy(() -> readFirstRow("SELECT `js.addBySql`() AS r")).hasMessageContaining("only reads");
      assertThatThrownBy(() -> readFirstRow("SELECT `js.addByApi`() AS r")).hasMessageContaining("only reads");
    } finally {
      database.rollback();
    }
    assertThat(items()).isEqualTo(1);
  }

  @Test
  void aFunctionThatCatchesTheRefusalStillWritesNothing() {
    try (final ResultSet rs = database.query("sql", "SELECT `js.caught`() AS r")) {
      assertThat(rs.next().<String>getProperty("r")).isEqualTo("refused");
    }
    assertThat(items()).isEqualTo(1);
  }

  @Test
  void theLimitHoldsForTheFunctionsAFunctionCalls() {
    assertThatThrownBy(() -> readFirstRow("SELECT `js.viaOther`() AS r")).hasMessageContaining("only reads");
    assertThatThrownBy(() -> readFirstRow("SELECT `sqlside.viaJs`() AS r")).hasMessageContaining("only reads");
    assertThat(items()).isEqualTo(1);
  }

  @Test
  void aFunctionOfASubqueryOrAProjectionOfAScriptIsLimitedToo() {
    assertThatThrownBy(() -> readFirstRow("SELECT FROM (SELECT `js.addBySql`() AS r)")).hasMessageContaining("only reads");
    assertThatThrownBy(() -> readFirstRow("SELECT FROM Item WHERE `js.addBySql`() = 1")).hasMessageContaining("only reads");
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query("sqlscript", "SELECT `js.addBySql`() AS r;")) {
        while (rs.hasNext())
          rs.next();
      }
    }).hasMessageContaining("only reads");
    assertThat(items()).isEqualTo(1);
  }

  @Test
  void aFunctionThatWritesThroughTheAsyncExecutorIsRefusedUnderAQuery() {
    database.command("sql", "DEFINE FUNCTION js.addAsync \"database.async().createRecord(database.newDocument('Item').set('n', 6),"
        + " null); return 1;\" LANGUAGE js");

    assertThatThrownBy(() -> readFirstRow("SELECT `js.addAsync`() AS r")).hasMessageContaining("only reads");
    database.async().waitCompletion();
    assertThat(items()).isEqualTo(1);
  }

  @Test
  void aCommandIsNotLimited() {
    // The routes that answer a command run it inside a transaction of their own
    database.begin();
    try {
      try (final ResultSet rs = database.command("sql", "SELECT `js.addBySql`() AS r")) {
        assertThat(rs.next().<Number>getProperty("r").intValue()).isEqualTo(1);
      }
      assertThat(items()).isEqualTo(2);

      try (final ResultSet rs = database.command("sql", "SELECT `js.viaCommand`() AS r")) {
        assertThat(rs.next().<Number>getProperty("r").intValue()).isEqualTo(1);
      }
      assertThat(items()).isEqualTo(3);
    } finally {
      database.commit();
    }
    assertThat(items()).isEqualTo(3);
  }

  @Test
  void aQueryThatFailedLeavesNoLimitOnTheThread() {
    assertThatThrownBy(() -> readFirstRow("SELECT `js.addBySql`() AS r")).hasMessageContaining("only reads");

    database.transaction(() -> database.newDocument("Item").set("n", 7).save());
    assertThat(items()).isEqualTo(2);
    database.transaction(() -> database.command("sql", "INSERT INTO Item SET n = 8"));
    assertThat(items()).isEqualTo(3);
    database.begin();
    try (final ResultSet rs = database.command("sql", "SELECT `js.addBySql`() AS r")) {
      assertThat(rs.next().<Number>getProperty("r").intValue()).isEqualTo(1);
    } finally {
      database.commit();
    }
    assertThat(items()).isEqualTo(4);
  }

  @Test
  void theLimitIsOfTheThreadThatRunsTheQuery() throws Exception {
    final AtomicReference<Throwable> other = new AtomicReference<>();
    final Thread writer = new Thread(() -> {
      try {
        database.transaction(() -> database.newDocument("Item").set("n", 9).save());
      } catch (final Throwable t) {
        other.set(t);
      }
    });
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT `js.addBySql`() AS r")) {
        // Another thread writes while this one is inside the query
        writer.start();
        try {
          writer.join();
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        while (rs.hasNext())
          rs.next();
      }
    }).hasMessageContaining("only reads");

    assertThat(other.get()).isNull();
    assertThat(items()).isEqualTo(2);
  }

  // Regression: #14679 the text of eval() is parsed when it runs, after the statement around it was classified
  @Test
  void aFunctionCalledByTheConditionOfEvalIsLimitedToo() {
    assertThatThrownBy(() -> readFirstRow("SELECT eval('`js.addBySql`() = 1') AS v")).hasMessageContaining("only reads");
    assertThatThrownBy(() -> readFirstRow("SELECT eval('`js.addByApi`() = 1') AS v")).hasMessageContaining("only reads");
    assertThatThrownBy(() -> readFirstRow("SELECT eval('`sqlside.viaJs`() = 1') AS v")).hasMessageContaining("only reads");
    assertThat(items()).isEqualTo(1);

    try (final ResultSet rs = database.query("sql", "SELECT eval('`js.countAll`() = 1') AS v")) {
      assertThat(rs.next().<Boolean>getProperty("v")).isTrue();
    }
  }

  // Regression: #14679 the astar customHeuristicFormula option names its function in a text, which no statement reads as a call:
  // the function ran with no limit, and what it wrote in the transaction of the route, or in one of its own, was kept
  @Test
  void aFunctionNamedByTheAstarOptionIsLimitedToo() {
    database.getSchema().createVertexType("Node");
    database.getSchema().createEdgeType("Link");
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("Node").set("name", "a").save();
      final MutableVertex b = database.newVertex("Node").set("name", "b").save();
      a.newEdge("Link", b).set("weight", 1.0).save();
    });

    assertThatThrownBy(() -> readFirstRow(pathBy("js.addInTransaction"))).hasMessageContaining("only reads");
    assertThatThrownBy(() -> drain("opencypher", "MATCH (a:Node {name: 'a'}), (b:Node {name: 'b'}) RETURN sql.astar(a, b, 'weight', "
        + "{direction: 'OUT', customHeuristicFormula: 'js.addInTransaction'}) AS path")).hasMessageContaining("only reads");
    database.begin();
    try {
      assertThatThrownBy(() -> readFirstRow(pathBy("js.addBySql"))).hasMessageContaining("only reads");
      assertThatThrownBy(() -> readFirstRow(pathBy("js.addByApi"))).hasMessageContaining("only reads");
      assertThatThrownBy(() -> readFirstRow(pathBy("js.makeType"))).hasMessageContaining("only reads");
      assertThat(items()).isEqualTo(1);
    } finally {
      database.rollback();
    }
    assertThat(items()).isEqualTo(1);
    assertThat(database.getSchema().existsType("Made")).isFalse();

    // A heuristic that only reads still drives the search of a query
    try (final ResultSet rs = database.query("sql", pathBy("js.countAll"))) {
      assertThat(rs.stream().count()).isEqualTo(2);
    }
  }

  // Regression: #14679 the estimate of a search is a value, so the function that answers it only reads under a command too, as
  // a function written in SQL that writes is refused there
  @Test
  void aFunctionNamedByTheAstarOptionOnlyReadsUnderACommandToo() {
    database.getSchema().createVertexType("Node");
    database.getSchema().createEdgeType("Link");
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("Node").set("name", "a").save();
      final MutableVertex b = database.newVertex("Node").set("name", "b").save();
      a.newEdge("Link", b).set("weight", 1.0).save();
    });

    database.begin();
    try {
      assertThatThrownBy(() -> {
        try (final ResultSet rs = database.command("sql", pathBy("js.addByApi"))) {
          while (rs.hasNext())
            rs.next();
        }
      }).hasMessageContaining("only reads");
      try (final ResultSet rs = database.command("sql", pathBy("js.countAll"))) {
        assertThat(rs.stream().count()).isEqualTo(2);
      }
      // The limit is of the estimate alone: the command that ran the search still writes
      try (final ResultSet rs = database.command("sql", "SELECT `js.addByApi`() AS r")) {
        assertThat(rs.next().<Number>getProperty("r").intValue()).isEqualTo(1);
      }
    } finally {
      database.commit();
    }
    assertThat(items()).isEqualTo(2);
  }

  // Regression: #14679 the 'where' of a vector search is a text too, parsed while the statement runs
  @Test
  void aFunctionCalledByTheConditionOfAVectorSearchIsLimitedToo() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Passage");
      database.command("sql", "CREATE PROPERTY Passage.embedding ARRAY_OF_FLOATS");
      database.command("sql", "CREATE INDEX ON Passage (embedding) LSM_VECTOR METADATA { dimensions: 4, similarity: 'COSINE' }");
    });
    database.transaction(() -> {
      for (int i = 0; i < 8; i++)
        database.newDocument("Passage").set("embedding", new float[] { 1.0f, 0.1f * i, 0.2f, 0.0f }).save();
    });

    database.begin();
    try {
      // Regression: #15253 the refusal is the statement's own answer, as eval() gives it: not a failure of the index with the
      // refusal as its cause
      assertThatThrownBy(() -> readFirstRow(neighborsWhere("`js.addByApi`() = 1"))).isInstanceOf(QueryNotIdempotentException.class)
          .hasMessageContaining("only reads");
      assertThatThrownBy(() -> readFirstRow(neighborsWhere("`js.addBySql`() = 1"))).isInstanceOf(QueryNotIdempotentException.class)
          .hasMessageContaining("only reads");
      assertThat(items()).isEqualTo(1);
    } finally {
      database.rollback();
    }
    assertThat(items()).isEqualTo(1);

    try (final ResultSet rs = database.query("sql", neighborsWhere("`js.countAll`() = 1"))) {
      assertThat(rs.stream().count()).isEqualTo(3);
    }
  }

  private static String neighborsWhere(final String condition) {
    return "SELECT expand(`vector.neighbors`('Passage[embedding]', [1.0, 0.2, 0.2, 0.0], 3, { where: '" + condition + "' }))";
  }

  private static final String PATH_ENDS = "(SELECT FROM Node WHERE name = 'a'), (SELECT FROM Node WHERE name = 'b')";

  private static String pathOptions(final String heuristicFunction) {
    return "{'direction':'OUT','customHeuristicFormula':'" + heuristicFunction + "'}";
  }

  private static String pathBy(final String heuristicFunction) {
    return "SELECT expand(astar(" + PATH_ENDS + ", 'weight', " + pathOptions(heuristicFunction) + ")) AS path";
  }

  private void drain(final String language, final String statement) {
    try (final ResultSet rs = database.query(language, statement)) {
      while (rs.hasNext())
        rs.next();
    }
  }

  @Test
  void aCypherQueryRefusesTheCallToAScriptBeforeItRuns() {
    // openCypher does not classify the body of a function of a library, so a query that calls one is not a query
    assertThatThrownBy(() -> drain("opencypher", "RETURN js.countAll() AS r")).isInstanceOf(QueryNotIdempotentException.class);
    assertThatThrownBy(() -> drain("opencypher", "RETURN js.addBySql() AS r")).isInstanceOf(QueryNotIdempotentException.class);
    assertThatThrownBy(() -> drain("opencypher", "UNWIND [1, 2] AS x RETURN js.makeType() AS r"))
        .isInstanceOf(QueryNotIdempotentException.class);
    assertThat(items()).isEqualTo(1);
    assertThat(database.getSchema().existsType("Made")).isFalse();
  }

  @Test
  void aCypherCommandIsNotLimited() {
    database.begin();
    try {
      try (final ResultSet rs = database.command("opencypher", "RETURN js.addBySql() AS r")) {
        assertThat(rs.next().<Number>getProperty("r").intValue()).isEqualTo(1);
      }
    } finally {
      database.commit();
    }
    assertThat(items()).isEqualTo(2);
  }

  @Test
  void aStatementAnalyzedAsReadingRunsAsAQueryDoes() {
    // The route of the MCP query tool: the statement is analyzed, found to write nothing, and executed from the analysis
    final QueryEngine.AnalyzedQuery analyzed = database.getQueryEngine("sql").analyze("SELECT `js.addBySql`() AS r");
    assertThat(analyzed.writesNothing()).isTrue();

    assertThatThrownBy(() -> {
      try (final ResultSet rs = analyzed.execute(Map.of())) {
        while (rs.hasNext())
          rs.next();
      }
    }).hasMessageContaining("only reads");
    assertThat(items()).isEqualTo(1);
  }
}
