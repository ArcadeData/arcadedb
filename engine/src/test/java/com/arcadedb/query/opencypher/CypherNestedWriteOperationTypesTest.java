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
import com.arcadedb.query.OperationType;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.procedures.control.DoWhen;
import org.junit.jupiter.api.Test;

import java.util.EnumSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code analyze().getOperationTypes()} of an openCypher statement declares every kind of write the statement can run, not
 * only the ones its top-level clauses spell: a write inside a {@code CALL { ... }} subquery, a {@code FOREACH} body, a branch
 * of a {@code UNION} or a conditional query, or a write procedure call next to another clause is declared too. A permission
 * gate that reads the declared types (the MCP {@code execute_command} tool) refuses what the identity may not do whatever
 * clause the write is nested in.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherNestedWriteOperationTypesTest extends TestHelper {

  private Set<OperationType> operationTypes(final String query) {
    return database.getQueryEngine("opencypher").analyze(query).getOperationTypes();
  }

  @Test
  void aSubqueryWriteIsDeclaredNextToATopLevelCreate() {
    assertThat(operationTypes("CREATE (a:Person {name: 'x'}) WITH a CALL { MATCH (b:Person) DETACH DELETE b } RETURN a"))
        .containsExactlyInAnyOrder(OperationType.CREATE, OperationType.DELETE);
    assertThat(operationTypes("CREATE (a:Person {name: 'x'}) WITH a CALL { MATCH (b:Person) SET b.name = 'y' } RETURN a"))
        .containsExactlyInAnyOrder(OperationType.CREATE, OperationType.UPDATE);
    assertThat(operationTypes("CREATE (a:Person {name: 'x'}) WITH a CALL { MATCH (b:Person) REMOVE b.name } RETURN a"))
        .containsExactlyInAnyOrder(OperationType.CREATE, OperationType.UPDATE);
    assertThat(operationTypes("CREATE (a:Person {name: 'x'}) WITH a CALL { MERGE (b:Person {name: 'z'}) } RETURN a"))
        .containsExactlyInAnyOrder(OperationType.CREATE, OperationType.UPDATE);
  }

  @Test
  void aSubqueryWriteIsDeclaredWhenTheOuterStatementOnlyReads() {
    assertThat(operationTypes("MATCH (a:Person) CALL (a) { CREATE (:Person {name: 'x'}) } RETURN a"))
        .containsExactly(OperationType.CREATE);
    assertThat(operationTypes("MATCH (a:Person) CALL (a) { SET a.name = 'y' } RETURN a"))
        .containsExactly(OperationType.UPDATE);
    assertThat(operationTypes("MATCH (a:Person) CALL (a) { DETACH DELETE a } RETURN 1 AS one"))
        .containsExactly(OperationType.DELETE);
  }

  @Test
  void aWriteTwoSubqueriesDeepIsDeclared() {
    assertThat(operationTypes("CREATE (a:Person) WITH a CALL { CALL { MATCH (b:Person) DELETE b } } RETURN a"))
        .containsExactlyInAnyOrder(OperationType.CREATE, OperationType.DELETE);
  }

  @Test
  void aBatchedSubqueryWriteIsDeclared() {
    assertThat(operationTypes("CREATE (a:Person) WITH a CALL { MATCH (b:Person) DELETE b } IN TRANSACTIONS RETURN a"))
        .containsExactlyInAnyOrder(OperationType.CREATE, OperationType.DELETE);
  }

  @Test
  void aForeachWriteIsDeclaredNextToATopLevelCreate() {
    assertThat(operationTypes("CREATE (a:Person {name: 'x'}) WITH a FOREACH (i IN [1] | SET a.name = 'y') RETURN a"))
        .containsExactlyInAnyOrder(OperationType.CREATE, OperationType.UPDATE);
    assertThat(operationTypes("CREATE (a:Person {name: 'x'}) WITH a FOREACH (i IN [a] | DELETE i) RETURN 1 AS one"))
        .containsExactlyInAnyOrder(OperationType.CREATE, OperationType.DELETE);
    assertThat(operationTypes("CREATE (a:Person {name: 'x'}) WITH a FOREACH (i IN [a] | REMOVE i.name) RETURN a"))
        .containsExactlyInAnyOrder(OperationType.CREATE, OperationType.UPDATE);
    assertThat(operationTypes("CREATE (a:Person {name: 'x'}) WITH a FOREACH (i IN [1] | MERGE (:Person {name: 'z'})) RETURN a"))
        .containsExactlyInAnyOrder(OperationType.CREATE, OperationType.UPDATE);
  }

  @Test
  void aNestedForeachWriteIsDeclared() {
    assertThat(operationTypes("CREATE (a:Person) WITH a FOREACH (i IN [1] | FOREACH (j IN [a] | DELETE j)) RETURN 1 AS one"))
        .containsExactlyInAnyOrder(OperationType.CREATE, OperationType.DELETE);
  }

  @Test
  void aForeachWriteIsDeclaredWhenTheOuterStatementOnlyReads() {
    assertThat(operationTypes("MATCH (a:Person) FOREACH (i IN [1] | SET a.name = 'y') RETURN a"))
        .containsExactly(OperationType.UPDATE);
    assertThat(operationTypes("MATCH (a:Person) FOREACH (i IN [1] | CREATE (:Person {name: 'x'})) RETURN a"))
        .containsExactly(OperationType.CREATE);
  }

  @Test
  void aSubqueryAndAForeachNestedTogetherAreDeclared() {
    assertThat(operationTypes("CREATE (a:Person) WITH a CALL { MATCH (b:Person) FOREACH (i IN [b] | DELETE i) } RETURN a"))
        .containsExactlyInAnyOrder(OperationType.CREATE, OperationType.DELETE);
  }

  @Test
  void aSecondSetClauseIsDeclared() {
    assertThat(operationTypes("CREATE (a:Person) WITH a SET a.x = 1 WITH a SET a.y = 2 RETURN a"))
        .containsExactlyInAnyOrder(OperationType.CREATE, OperationType.UPDATE);
  }

  @Test
  void aNestedWriteInAUnionBranchIsDeclared() {
    assertThat(operationTypes(
        "CREATE (a:Person) RETURN a AS n UNION MATCH (m:Person) CALL (m) { DETACH DELETE m } RETURN m AS n"))
        .containsExactlyInAnyOrder(OperationType.CREATE, OperationType.DELETE);
    assertThat(operationTypes(
        "CREATE (a:Person) RETURN a AS n UNION MATCH (m:Person) FOREACH (i IN [1] | SET m.y = 1) RETURN m AS n"))
        .containsExactlyInAnyOrder(OperationType.CREATE, OperationType.UPDATE);
    assertThat(operationTypes(
        "MATCH (a:Person) RETURN a AS n UNION ALL MATCH (m:Person) CALL (m) { DETACH DELETE m } RETURN m AS n"))
        .containsExactly(OperationType.DELETE);
  }

  @Test
  void aNestedWriteInAConditionalBranchIsDeclared() {
    assertThat(operationTypes("WHEN $mode = 1 THEN CREATE (a:Person) RETURN a AS n "
        + "ELSE MATCH (m:Person) CALL (m) { DETACH DELETE m } RETURN m AS n"))
        .containsExactlyInAnyOrder(OperationType.CREATE, OperationType.DELETE);
    assertThat(operationTypes("WHEN $mode = 1 THEN MATCH (m:Person) RETURN m AS n "
        + "WHEN $mode = 2 THEN MATCH (m:Person) FOREACH (i IN [1] | SET m.y = 1) RETURN m AS n"))
        .containsExactly(OperationType.UPDATE);
  }

  @Test
  void aWriteProcedureCallNextToATopLevelCreateDeclaresEveryDataWrite() {
    final Set<OperationType> everyDataWrite = Set.of(OperationType.CREATE, OperationType.UPDATE, OperationType.DELETE);
    assertThat(operationTypes("CREATE (a:Person) WITH a CALL merge.node(['Person'], {name: 'X'}, {}) YIELD node RETURN node"))
        .isEqualTo(everyDataWrite);
    assertThat(operationTypes(
        "CREATE (a:Person) WITH a CALL { CALL merge.node(['Person'], {name: 'X'}, {}) YIELD node RETURN node } RETURN a"))
        .isEqualTo(everyDataWrite);
    assertThat(operationTypes("CALL merge.node(['Person'], {name: 'X'}, {}) YIELD node RETURN node")).isEqualTo(everyDataWrite);
  }

  @Test
  void anUnresolvedFunctionCallNextToATopLevelCreateDeclaresEveryDataWrite() {
    final Set<OperationType> everyDataWrite = Set.of(OperationType.CREATE, OperationType.UPDATE, OperationType.DELETE);
    assertThat(operationTypes("CREATE (a:Person) RETURN unknownlibrary.run(a) AS r")).isEqualTo(everyDataWrite);
    assertThat(operationTypes("CREATE (a:Person) WITH a CALL { RETURN unknownlibrary.run(1) AS r } RETURN a"))
        .isEqualTo(everyDataWrite);
  }

  @Test
  void aFunctionCalledInAWhenConditionDeclaresEveryDataWrite() {
    final Set<OperationType> everyDataWrite = Set.of(OperationType.CREATE, OperationType.UPDATE, OperationType.DELETE);
    final String readOnlyBranches = " THEN MATCH (m:Person) RETURN m AS n ELSE MATCH (m:Person) RETURN m AS n";
    assertThat(operationTypes("WHEN unknownlibrary.run($mode)" + readOnlyBranches)).isEqualTo(everyDataWrite);
    assertThat(operationTypes("WHEN $mode = 1 THEN MATCH (m:Person) RETURN m AS n WHEN unknownlibrary.run($mode) THEN MATCH (m:Person) "
        + "RETURN m AS n")).isEqualTo(everyDataWrite);
    assertThat(operationTypes("WHEN unknownlibrary.run($mode) THEN CREATE (a:Person) RETURN a AS n ELSE MATCH (m:Person) RETURN m AS n"))
        .isEqualTo(everyDataWrite);
    assertThat(database.getQueryEngine("opencypher").analyze("WHEN unknownlibrary.run($mode)" + readOnlyBranches).isIdempotent())
        .isFalse();
  }

  @Test
  void aBuiltInFunctionCalledInAWhenConditionStaysARead() {
    final String query = "WHEN toInteger($mode) = 1 THEN MATCH (m:Person) RETURN m AS n ELSE MATCH (m:Person) RETURN m AS n";
    assertThat(operationTypes(query)).containsExactly(OperationType.READ);
    assertThat(database.getQueryEngine("opencypher").analyze(query).isIdempotent()).isTrue();
  }

  @Test
  void aSchemaProcedureInASubqueryDeclaresTheSchemaChange() {
    assertThat(operationTypes("CALL { CALL db.analyticalView.drop('roads') YIELD name RETURN name } RETURN name"))
        .containsExactly(OperationType.SCHEMA);
    assertThat(operationTypes(
        "CREATE (a:Person) WITH a CALL { CALL db.analyticalView.drop('roads') YIELD name RETURN name } RETURN a"))
        .containsExactlyInAnyOrder(OperationType.SCHEMA, OperationType.CREATE);
  }

  private static final Set<OperationType> EVERY_OPERATION = Set.of(OperationType.CREATE, OperationType.UPDATE, OperationType.DELETE,
      OperationType.SCHEMA, OperationType.ADMIN);

  /** {@code apoc.do.when} with literal branches: the first one runs when the condition holds, the second otherwise. */
  private static String doWhen(final String ifBranch, final String elseBranch) {
    return "CALL apoc.do.when(true, " + ifBranch + ", " + elseBranch + ") YIELD value RETURN value";
  }

  @Test
  void aBranchOfDoWhenDeclaresTheTypesOfTheStatementItRuns() {
    final String adminBranch = "\"CREATE USER branchprobe SET PASSWORD 'ProbePass1!'\"";
    final String dropUserBranch = "\"DROP USER branchprobe IF EXISTS\"";
    final String showUsersBranch = "'SHOW USERS'";
    assertThat(operationTypes(doWhen(adminBranch, "''"))).containsExactly(OperationType.ADMIN);
    assertThat(operationTypes(doWhen(dropUserBranch, "''"))).containsExactly(OperationType.ADMIN);
    assertThat(operationTypes(doWhen(showUsersBranch, "''"))).containsExactly(OperationType.ADMIN);
    // The second branch counts as the first, and so does the call with the optional trailing argument written
    assertThat(operationTypes(doWhen("'RETURN 1 AS one'", adminBranch))).containsExactly(OperationType.ADMIN);
    assertThat(operationTypes("CALL apoc.do.when(true, " + adminBranch + ", '', {}) YIELD value RETURN value"))
        .containsExactly(OperationType.ADMIN);
    assertThat(operationTypes("CALL apoc.do.when(true, 'RETURN 1 AS one', " + adminBranch + ", {}) YIELD value RETURN value"))
        .containsExactly(OperationType.ADMIN);
  }

  @Test
  void aBranchOfDoWhenThatOnlyListsRunningStatementsIsNotARead() {
    final QueryEngine.AnalyzedQuery analyzed = database.getQueryEngine("opencypher").analyze(doWhen("'SHOW TRANSACTIONS'", "''"));
    assertThat(analyzed.getOperationTypes()).containsExactly(OperationType.ADMIN);
    assertThat(analyzed.isIdempotent()).isFalse();
  }

  @Test
  void aSchemaChangingBranchOfDoWhenDeclaresTheSchemaChange() {
    assertThat(operationTypes(doWhen("'CREATE CONSTRAINT FOR (p:Person) REQUIRE p.id IS UNIQUE'", "''")))
        .containsExactly(OperationType.SCHEMA);
    assertThat(operationTypes(doWhen("'RETURN 1 AS one'", "'DROP CONSTRAINT branchprobe IF EXISTS'")))
        .containsExactly(OperationType.SCHEMA);
    assertThat(operationTypes(doWhen("'CREATE INDEX FOR (p:Person) ON (p.name)'", "''"))).containsExactly(OperationType.SCHEMA);
    assertThat(operationTypes(doWhen("'CALL db.analyticalView.drop(\\'roads\\') YIELD name RETURN name'", "''")))
        .containsExactly(OperationType.SCHEMA);
  }

  @Test
  void aDataWritingBranchOfDoWhenDeclaresTheDataWritesItRuns() {
    assertThat(operationTypes(doWhen("'CREATE (n:Person) RETURN n'", "''"))).containsExactly(OperationType.CREATE);
    assertThat(operationTypes(doWhen("'MATCH (n:Person) SET n.name = 1 RETURN n'", "''"))).containsExactly(OperationType.UPDATE);
    assertThat(operationTypes(doWhen("'MATCH (n:Person) DELETE n'", "''"))).containsExactly(OperationType.DELETE);
    assertThat(operationTypes(doWhen("'CREATE (n:Person) RETURN n'", "'MATCH (n:Person) DELETE n'")))
        .containsExactlyInAnyOrder(OperationType.CREATE, OperationType.DELETE);
    // A branch that is not given, written as the null literal or left blank, runs nothing
    assertThat(operationTypes(doWhen("'CREATE (n:Person) RETURN n'", "null"))).containsExactly(OperationType.CREATE);
  }

  @Test
  void aBranchOfDoWhenThatIsNotWrittenOutDeclaresEveryOperation() {
    assertThat(operationTypes("CALL apoc.do.when(true, $branch, '') YIELD value RETURN value")).isEqualTo(EVERY_OPERATION);
    assertThat(operationTypes("CALL apoc.do.when(true, 'RETURN 1 AS one', $branch) YIELD value RETURN value"))
        .isEqualTo(EVERY_OPERATION);
    assertThat(operationTypes("CALL apoc.do.when(true, 'CREATE USER branch' + 'probe SET PASSWORD \\'x\\'', '') YIELD value RETURN value"))
        .isEqualTo(EVERY_OPERATION);
    assertThat(operationTypes("WITH 'RETURN 1 AS one' AS branch CALL apoc.do.when(true, branch, '') YIELD value RETURN value"))
        .isEqualTo(EVERY_OPERATION);
    // A text that does not parse as written is not known to run nothing
    assertThat(operationTypes(doWhen("'NOT CYPHER AT ALL'", "''"))).isEqualTo(EVERY_OPERATION);
  }

  @Test
  void aBranchOfDoWhenThatReadsOrCannotRunStaysARead() {
    assertThat(operationTypes(doWhen("'RETURN 1 AS one'", "'RETURN 2 AS one'"))).containsExactly(OperationType.READ);
    assertThat(operationTypes("CALL apoc.do.when(true, 'RETURN 1') YIELD value RETURN value")).containsExactly(OperationType.READ);
    assertThat(operationTypes(doWhen("1", "''"))).containsExactly(OperationType.READ);
  }

  @Test
  void aBranchOfDoWhenThatIsNotATextRunsNothingNextToABranchThatWrites() {
    // A literal that is not a text is refused when the call runs, and a blank one runs nothing: only the other branch counts
    assertThat(operationTypes(doWhen("'CREATE (n:Person) RETURN n'", "1"))).containsExactly(OperationType.CREATE);
    assertThat(operationTypes(doWhen("true", "'MATCH (n:Person) DELETE n'"))).containsExactly(OperationType.DELETE);
    assertThat(operationTypes(doWhen("'  '", "'MATCH (n:Person) DELETE n'"))).containsExactly(OperationType.DELETE);
  }

  @Test
  void aBranchOfDoWhenThatControlsTheSessionOrTheTransactionDeclaresEveryDataWrite() {
    // Not read-only (HA routes them to the leader) yet no operation of their own: the call counts as every data write
    final Set<OperationType> everyDataWrite = Set.of(OperationType.CREATE, OperationType.UPDATE, OperationType.DELETE);
    assertThat(operationTypes(doWhen("'COMMIT'", "''"))).isEqualTo(everyDataWrite);
    assertThat(operationTypes(doWhen("'RETURN 1 AS one'", "'START TRANSACTION'"))).isEqualTo(everyDataWrite);
    assertThat(operationTypes(doWhen("'SESSION RESET'", "''"))).isEqualTo(everyDataWrite);
  }

  @Test
  void aCallOfDoWhenThatDeclaresNoWriteIsEveryDataWrite() {
    final Set<OperationType> everyDataWrite = Set.of(OperationType.CREATE, OperationType.UPDATE, OperationType.DELETE);
    // The null branch is not told apart from one that is not written out, so the call is a write that declares no type
    assertThat(operationTypes(doWhen("'RETURN 1 AS one'", "null"))).isEqualTo(everyDataWrite);
    assertThat(database.getQueryEngine("opencypher").analyze(doWhen("'RETURN 1 AS one'", "null")).isIdempotent()).isFalse();
    // Inside a subquery body too: a body that writes never declares less than one kind of write
    assertThat(operationTypes("MATCH (a:Person) CALL (a) { " + doWhen("'RETURN 1 AS one'", "null") + " } RETURN a"))
        .isEqualTo(everyDataWrite);
  }

  @Test
  void aCallOfDoWhenThatIsRefusedWhenItRunsDeclaresNoTypeNextToATopLevelWrite() {
    // Two arguments: refused by the argument check before a branch can run, so the call adds nothing to the CREATE
    assertThat(operationTypes("CREATE (a:Person) WITH a CALL apoc.do.when(true, 'SHOW USERS') YIELD value RETURN a"))
        .containsExactly(OperationType.CREATE);
  }

  @Test
  void aCallOfAProcedureThatIsNotRegisteredDeclaresEveryDataWrite() {
    final Set<OperationType> everyDataWrite = Set.of(OperationType.CREATE, OperationType.UPDATE, OperationType.DELETE);
    assertThat(operationTypes("CALL unknownlibrary.run(1) YIELD value RETURN value")).isEqualTo(everyDataWrite);
    assertThat(operationTypes("CREATE (a:Person) WITH a CALL unknownlibrary.run(1) YIELD value RETURN a")).isEqualTo(everyDataWrite);
  }

  @Test
  void aCallOfDoWhenWithTheWrongNumberOfArgumentsDeclaresNothing() {
    final DoWhen doWhen = new DoWhen();
    final Expression branch = new LiteralExpression("CREATE (n:Person) RETURN n", "'CREATE (n:Person) RETURN n'");
    final Set<OperationType> operations = EnumSet.noneOf(OperationType.class);
    // Refused when the call runs, before a branch can: nothing of it is declared
    doWhen.collectWriteOperations(List.of(), operations);
    doWhen.collectWriteOperations(List.of(branch, branch), operations);
    doWhen.collectWriteOperations(List.of(branch, branch, branch, branch, branch), operations);
    assertThat(operations).isEmpty();
    doWhen.collectWriteOperations(List.of(branch, branch, branch), operations);
    assertThat(operations).containsExactly(OperationType.CREATE);
  }

  @Test
  void aServerControlStatementIsAReadOfItsOwn() {
    assertThat(operationTypes("START TRANSACTION")).containsExactly(OperationType.READ);
    assertThat(operationTypes("COMMIT")).containsExactly(OperationType.READ);
    assertThat(operationTypes("ROLLBACK")).containsExactly(OperationType.READ);
    assertThat(operationTypes("SESSION RESET")).containsExactly(OperationType.READ);
  }

  @Test
  void aStatementThatIsNotAReadAndDeclaresNoWriteIsEveryDataWrite() {
    final CypherStatement statement = new CypherStatement() {
      @Override
      public boolean isReadOnly() {
        return false;
      }
    };
    assertThat(statement.getOperationTypes()).isEqualTo(Set.of(OperationType.CREATE, OperationType.UPDATE, OperationType.DELETE));
  }

  @Test
  void aDoWhenNestedInsideADoWhenBranchDeclaresTheTypesOfTheInnerBranch() {
    final String inner = "CALL apoc.do.when(true, 'SHOW USERS', '') YIELD value RETURN value";
    assertThat(operationTypes(doWhen("\"" + inner + "\"", "''"))).containsExactly(OperationType.ADMIN);
    final String innerSchema = "CALL apoc.do.when(true, 'CREATE CONSTRAINT FOR (p:Person) REQUIRE p.id IS UNIQUE', '') YIELD value RETURN value";
    assertThat(operationTypes(doWhen("''", "\"" + innerSchema + "\""))).containsExactly(OperationType.SCHEMA);
  }

  @Test
  void aDoWhenInsideASubqueryAUnionBranchOrAConditionalBranchDeclaresTheTypesOfItsBranch() {
    final String call = "CALL apoc.do.when(true, 'SHOW USERS', '') YIELD value RETURN value";
    assertThat(operationTypes("CALL { " + call + " } RETURN value")).containsExactly(OperationType.ADMIN);
    assertThat(operationTypes("CREATE (a:Person) WITH a CALL { " + call + " } RETURN a"))
        .containsExactlyInAnyOrder(OperationType.CREATE, OperationType.ADMIN);
    assertThat(operationTypes("RETURN 1 AS value UNION " + call)).containsExactly(OperationType.ADMIN);
    assertThat(operationTypes("WHEN $mode = 1 THEN RETURN 1 AS value ELSE " + call)).containsExactly(OperationType.ADMIN);
  }

  @Test
  void aDoWhenNextToATopLevelWriteAddsTheTypesOfItsBranch() {
    assertThat(operationTypes("CREATE (a:Person) WITH a " + doWhen("'SHOW USERS'", "''")))
        .containsExactlyInAnyOrder(OperationType.CREATE, OperationType.ADMIN);
  }

  @Test
  void aStatementWithoutWritesStaysAReadAndTheTopLevelClausesKeepTheirTypes() {
    assertThat(operationTypes("MATCH (a:Person) CALL (a) { MATCH (a)-->(b) RETURN b } RETURN b"))
        .containsExactly(OperationType.READ);
    assertThat(operationTypes("MATCH (a:Person) FOREACH (i IN [] | SET a.x = 1) RETURN a")).containsExactly(OperationType.UPDATE);
    assertThat(operationTypes("CREATE (a:Person) RETURN a")).containsExactly(OperationType.CREATE);
    assertThat(operationTypes("MERGE (a:Person {name: 'x'}) RETURN a"))
        .containsExactlyInAnyOrder(OperationType.CREATE, OperationType.UPDATE);
    assertThat(operationTypes("MATCH (a:Person) DELETE a")).containsExactly(OperationType.DELETE);
    assertThat(operationTypes("MATCH (a:Person) SET a.x = 1")).containsExactly(OperationType.UPDATE);
    assertThat(operationTypes("MATCH (a:Person) REMOVE a.x")).containsExactly(OperationType.UPDATE);
  }
}
