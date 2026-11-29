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
import com.arcadedb.exception.UnknownProcedureException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/13721: {@code EXPLAIN} of a {@code CALL} that names nothing
 * the engine can resolve is refused with the unknown-procedure error the run gives (Neo4j: {@code ProcedureNotFound}, raised
 * while the statement is planned), instead of answering a plan. {@code CallStep} resolves the name only when a row reaches the
 * call, and EXPLAIN never runs the statement. Neo4j-Migrations decides whether the server has {@code dbms.procedures()} with
 * {@code EXPLAIN CALL dbms.procedures() ...}.
 */
class Issue13721ExplainUnknownProcedureTest extends TestHelper {

  private void explainViaQuery(final String statement) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + statement)) {
      rs.stream().toList();
    }
  }

  private void explainViaCommand(final String statement) {
    try (final ResultSet rs = database.command("opencypher", "EXPLAIN " + statement)) {
      rs.stream().toList();
    }
  }

  private void assertUnknownProcedure(final String statement, final String writtenName) {
    assertThatThrownBy(() -> explainViaQuery(statement)).as("query(): EXPLAIN " + statement)
        .isInstanceOf(UnknownProcedureException.class).hasMessageContaining("Unknown procedure/function: " + writtenName);
    assertThatThrownBy(() -> explainViaCommand(statement)).as("command(): EXPLAIN " + statement)
        .isInstanceOf(UnknownProcedureException.class).hasMessageContaining("Unknown procedure/function: " + writtenName);
  }

  /** The statements of the issue. */
  @Test
  void explainOfACallToAnUnknownProcedureIsRefused() {
    assertUnknownProcedure("CALL nosuch.proc() YIELD x RETURN x", "nosuch.proc");
    assertUnknownProcedure("CALL dbms.procedures() YIELD name RETURN count(*)", "dbms.procedures");
    assertUnknownProcedure("OPTIONAL CALL nosuch.proc() YIELD x RETURN x", "nosuch.proc");
  }

  /** The CALL is not the first clause, or sits where the top-level clauses do not show it: a subquery, a UNION branch. */
  @Test
  void explainOfAnUnknownProcedureInANestedPositionIsRefused() {
    assertUnknownProcedure("UNWIND [1] AS i CALL nosuch.proc() YIELD x RETURN x", "nosuch.proc");
    assertUnknownProcedure("CALL { CALL nosuch.inner() YIELD x RETURN x } RETURN x", "nosuch.inner");
    assertUnknownProcedure("RETURN 1 AS x UNION CALL nosuch.branch() YIELD x RETURN x", "nosuch.branch");
  }

  /**
   * The CALL is the body of a COUNT or COLLECT subquery expression, nested ones included, which no clause list shows. (An
   * EXISTS body is refused while it is parsed already, before EXPLAIN is considered.)
   */
  @Test
  void explainOfAnUnknownProcedureInASubqueryExpressionIsRefused() {
    assertUnknownProcedure("RETURN COUNT { CALL nosuchcount() YIELD x RETURN x } AS c", "nosuchcount");
    assertUnknownProcedure("RETURN COLLECT { CALL nosuchcollect() YIELD x RETURN x } AS l", "nosuchcollect");
    assertUnknownProcedure("MATCH (n) WHERE COUNT { CALL nosuchwhere() YIELD x RETURN x } > 0 RETURN n", "nosuchwhere");
    assertUnknownProcedure("CALL { RETURN COUNT { CALL nosuchdeep() YIELD x RETURN x } AS c } RETURN c", "nosuchdeep");
  }

  /** A subquery expression whose CALL resolves keeps its plan. */
  @Test
  void explainOfAResolvingProcedureInASubqueryExpressionStillPlans() {
    for (final String statement : List.of("RETURN COUNT { CALL db.labels() YIELD label RETURN label } AS c",
        "RETURN EXISTS { CALL db.labels() YIELD label RETURN label } AS e")) {
      explainViaQuery(statement);
      explainViaCommand(statement);
    }
  }

  /** The refusal names the procedure as written, whatever its case. */
  @Test
  void theRefusalNamesTheProcedureAsWritten() {
    assertUnknownProcedure("CALL No.Such.Proc() YIELD x RETURN x", "No.Such.Proc");
  }

  /** A name that resolves keeps its plan: a registered procedure and function, a user-defined function, an SQL function. */
  @Test
  void explainOfACallThatResolvesStillPlans() {
    database.command("sql", "CREATE DOCUMENT TYPE Issue13721Doc");
    database.command("sql", "DEFINE FUNCTION issue13721.write \"INSERT INTO Issue13721Doc SET a = 1\" LANGUAGE sql");

    for (final String statement : List.of(
        "CALL db.labels() YIELD label RETURN label",
        "UNWIND [1] AS i CALL db.labels() YIELD label RETURN label",
        "CALL { CALL db.labels() YIELD label RETURN label } RETURN label",
        "CALL text.indexOf('abc', 'b') YIELD value RETURN value",
        "CALL sql.abs(-1) YIELD value RETURN value",
        "CALL abs(-1) YIELD value RETURN value",
        "CALL issue13721.write()",
        "CREATE (:Issue13721Planned) WITH 1 AS one CALL db.labels() YIELD label RETURN label")) {
      explainViaQuery(statement);
      explainViaCommand(statement);
    }

    // EXPLAIN plans, it never runs: the user-defined function's body and the CREATE wrote nothing
    assertThat(database.countType("Issue13721Doc", false)).isZero();
    assertThat(database.getSchema().existsType("Issue13721Planned")).isFalse();
  }

  /** A statement without a CALL is planned as before. */
  @Test
  void explainOfAStatementWithoutACallStillPlans() {
    explainViaQuery("MATCH (n) RETURN n");
    explainViaCommand("CREATE (:Issue13721Plain) RETURN 1 AS x");
    assertThat(database.getSchema().existsType("Issue13721Plain")).isFalse();
  }
}
