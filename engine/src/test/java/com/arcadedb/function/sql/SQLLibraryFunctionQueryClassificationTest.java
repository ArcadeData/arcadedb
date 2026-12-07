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
package com.arcadedb.function.sql;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.QueryNotIdempotentException;
import com.arcadedb.exception.UnknownFunctionException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.OperationType;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A call into a function library runs the body of the function, which the statement that calls it never lists. The statement is
 * classified by what that body does: a body that writes makes the call a write, a body that only reads leaves it a read, and
 * the same holds for a function called by a body and for a call written inside the condition of {@code eval()}.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SQLLibraryFunctionQueryClassificationTest extends TestHelper {

  @BeforeEach
  void createItemsAndFunctions() {
    database.getSchema().createDocumentType("Item");
    database.transaction(() -> database.newDocument("Item").set("n", 1).save());

    database.command("sql", "DEFINE FUNCTION lib.add \"INSERT INTO Item SET n = :n\" PARAMETERS [n] LANGUAGE sql");
    database.command("sql", "DEFINE FUNCTION lib.countAll \"SELECT count(*) AS c FROM Item\" LANGUAGE sql");
    database.command("sql", "DEFINE FUNCTION lib.viaAdd \"SELECT `lib.add`(:n) AS r\" PARAMETERS [n] LANGUAGE sql");
    database.command("sql", "DEFINE FUNCTION lib.viaCount \"SELECT `lib.countAll`() AS r\" LANGUAGE sql");
    database.command("sql", "DEFINE FUNCTION lib.pingA \"SELECT `lib.pingB`() AS r\" LANGUAGE sql");
    database.command("sql", "DEFINE FUNCTION lib.pingB \"SELECT `lib.pingA`() AS r\" LANGUAGE sql");
    database.command("sql", "DEFINE FUNCTION lib.dropAll \"DELETE FROM Item\" LANGUAGE sql");
    database.command("sql", "DEFINE FUNCTION lib.estimate \"SELECT 0 AS h\" LANGUAGE sql");

    database.getSchema().createVertexType("Node");
    database.getSchema().createEdgeType("Link");
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("Node").set("name", "a").save();
      final MutableVertex b = database.newVertex("Node").set("name", "b").save();
      a.newEdge("Link", b).set("weight", 1.0).save();
    });
    // The routes that answer a query run it inside a transaction of their own: without one a write is not allowed to start
    database.begin();
  }

  private long count() {
    return database.countType("Item", true);
  }

  @Test
  void aCallToAFunctionThatInsertsIsNotAQuery() {
    assertThatThrownBy(() -> database.query("sql", "SELECT `lib.add`(7) AS r")).isInstanceOf(QueryNotIdempotentException.class);
    assertThatThrownBy(() -> database.query("sql", "SELECT `lib.add`(?) AS r", 7)).isInstanceOf(QueryNotIdempotentException.class);
    assertThatThrownBy(() -> database.query("sql", "SELECT FROM Item WHERE `lib.add`(7) IS NOT NULL"))
        .isInstanceOf(QueryNotIdempotentException.class);
    assertThatThrownBy(() -> database.query("sql", "SELECT `lib.dropAll`() AS r")).isInstanceOf(QueryNotIdempotentException.class);
    assertThat(count()).isEqualTo(1);
  }

  @Test
  void aCallToAFunctionThatReadsIsStillAQuery() {
    try (final ResultSet rs = database.query("sql", "SELECT `lib.countAll`() AS r")) {
      assertThat(rs.next().<Number>getProperty("r").longValue()).isEqualTo(1L);
    }
    try (final ResultSet rs = database.query("sql", "SELECT `lib.viaCount`() AS r")) {
      assertThat(rs.next().<Number>getProperty("r").longValue()).isEqualTo(1L);
    }
  }

  @Test
  void anUnquotedDottedNameDoesNotReachALibraryFunction() {
    // lib.add(7) reads as the method add() of a property called lib, so no function of the library runs from it
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.command("sql", "SELECT lib.add(7) AS r")) {
        rs.next();
      }
    }).isInstanceOf(UnknownFunctionException.class);
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.command("sql", "SELECT eval('lib.add(7) IS NOT NULL') AS v")) {
        rs.next();
      }
    }).isInstanceOf(UnknownFunctionException.class);
    assertThat(count()).isEqualTo(1);
  }

  @Test
  void aFunctionWhoseBodyIsAScriptOfReadsIsStillAQuery() {
    database.commit();
    database.command("sql", "DEFINE FUNCTION lib.scripted \"LET $a = (SELECT count(*) AS c FROM Item); "
        + "IF ($a.c[0] > 0) { SELECT 1 AS r; } ELSE { SELECT 2 AS r; }\" LANGUAGE sql");
    database.begin();

    assertThat(database.getQueryEngine("sql").analyze("SELECT `lib.scripted`() AS r").writesNothing()).isTrue();
    try (final ResultSet rs = database.query("sql", "SELECT `lib.scripted`() AS r")) {
      assertThat(rs.hasNext()).isTrue();
    }
  }

  @Test
  void aFunctionThatCallsAFunctionThatWritesIsNotAQuery() {
    assertThatThrownBy(() -> database.query("sql", "SELECT `lib.viaAdd`(7) AS r")).isInstanceOf(QueryNotIdempotentException.class);
    assertThat(count()).isEqualTo(1);
  }

  @Test
  void functionsThatCallEachOtherAreClassified() {
    final QueryEngine.AnalyzedQuery analyzed = database.getQueryEngine("sql").analyze("SELECT `lib.pingA`() AS r");
    // The cycle ends, and nothing in it writes
    assertThat(analyzed.writesNothing()).isTrue();
  }

  @Test
  void theScriptQueryPathRefusesTheSameCall() {
    assertThatThrownBy(() -> database.query("sqlscript", "SELECT `lib.add`(7) AS r;")).isInstanceOf(QueryNotIdempotentException.class);
    assertThat(count()).isEqualTo(1);
    try (final ResultSet rs = database.query("sqlscript", "SELECT `lib.countAll`() AS r;")) {
      assertThat(rs.hasNext()).isTrue();
    }
  }

  @Test
  void aCommandStillRunsAFunctionThatWrites() {
    try (final ResultSet rs = database.command("sql", "SELECT `lib.add`(7) AS r")) {
      rs.next();
    }
    assertThat(count()).isEqualTo(2);
    try (final ResultSet rs = database.command("sqlscript", "SELECT `lib.add`(8) AS r;")) {
      rs.next();
    }
    assertThat(count()).isEqualTo(3);
  }

  @Test
  void theAnalysisReportsWhatTheBodyDoes() {
    final QueryEngine engine = database.getQueryEngine("sql");

    final QueryEngine.AnalyzedQuery write = engine.analyze("SELECT `lib.add`(7) AS r");
    assertThat(write.isIdempotent()).isFalse();
    assertThat(write.writesNothing()).isFalse();
    assertThat(write.getOperationTypes()).contains(OperationType.CREATE);

    final QueryEngine.AnalyzedQuery delete = engine.analyze("SELECT `lib.dropAll`() AS r");
    assertThat(delete.writesNothing()).isFalse();
    assertThat(delete.getOperationTypes()).contains(OperationType.DELETE);

    final QueryEngine.AnalyzedQuery nested = engine.analyze("SELECT `lib.viaAdd`(7) AS r");
    assertThat(nested.writesNothing()).isFalse();
    assertThat(nested.getOperationTypes()).contains(OperationType.CREATE);

    final QueryEngine.AnalyzedQuery read = engine.analyze("SELECT `lib.countAll`() AS r");
    assertThat(read.isIdempotent()).isTrue();
    assertThat(read.writesNothing()).isTrue();
    assertThat(read.getOperationTypes()).containsExactly(OperationType.READ);

    final QueryEngine.AnalyzedQuery script = database.getQueryEngine("sqlscript").analyze("SELECT `lib.add`(7) AS r;");
    assertThat(script.isIdempotent()).isFalse();
    assertThat(script.getOperationTypes()).contains(OperationType.CREATE);
  }

  @Test
  void aFunctionRedefinedWithAWritingBodyIsClassifiedByTheNewBody() {
    assertThat(database.getQueryEngine("sql").analyze("SELECT `lib.countAll`() AS r").writesNothing()).isTrue();

    database.commit();
    database.command("sql", "DELETE FUNCTION lib.countAll");
    database.command("sql", "DEFINE FUNCTION lib.countAll \"DELETE FROM Item\" LANGUAGE sql");
    database.begin();

    assertThat(database.getQueryEngine("sql").analyze("SELECT `lib.countAll`() AS r").writesNothing()).isFalse();
    assertThatThrownBy(() -> database.query("sql", "SELECT `lib.countAll`() AS r")).isInstanceOf(QueryNotIdempotentException.class);
    assertThat(count()).isEqualTo(1);
  }

  @Test
  void aCallInsideTheConditionOfEvalIsClassifiedByTheBodyToo() {
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT eval('`lib.add`(7) IS NOT NULL') AS v")) {
        rs.next();
      }
    }).isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("cannot contain a statement that writes");
    assertThat(count()).isEqualTo(1);

    try (final ResultSet rs = database.query("sql", "SELECT eval('`lib.countAll`() IS NOT NULL') AS v")) {
      assertThat(rs.next().<Boolean>getProperty("v")).isTrue();
    }
  }

  private ResultSet findPath(final String heuristicFunction) {
    return database.query("sql", "SELECT expand(astar((SELECT FROM Node WHERE name = 'a'), (SELECT FROM Node WHERE name = 'b'), "
        + "'weight', {'direction':'OUT','customHeuristicFormula':'" + heuristicFunction + "'})) AS path");
  }

  @Test
  void aFunctionNamedByAnOptionIsClassifiedByTheBodyToo() {
    assertThatThrownBy(() -> {
      try (final ResultSet rs = findPath("lib.add")) {
        while (rs.hasNext())
          rs.next();
      }
    }).isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("cannot name a function that writes");
    assertThat(count()).isEqualTo(1);

    try (final ResultSet rs = findPath("lib.estimate")) {
      assertThat(rs.hasNext()).isTrue();
    }
  }
}
