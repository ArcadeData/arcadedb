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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.BasicDatabase;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import com.arcadedb.query.opencypher.query.ShowCommandTail;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapBudgetTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@code YIELD}/{@code WHERE} tail of a {@code SHOW} command is the clause the {@code SHOW} grammar defines - {@code YIELD},
 * its {@code ORDER BY}/{@code SKIP}/{@code LIMIT}/{@code WHERE}, then a {@code RETURN} - and what it produces is bounded by the
 * element cap and the heap budget of the queries, like the rows any other operation buffers. A command that is not a
 * {@code SHOW} ({@code CALL dbms.components() YIELD ...}) keeps the clauses a {@code CALL} may be followed by, under the same bounds.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ShowCommandTailBoundsTest extends TestHelper {
  private static final List<String> DATABASE_FIELDS = List.of("name", "type", "access");

  private static final List<List<Object>> DATABASE_ROWS = List.of(
      List.of("alpha", "standard", "read-write"),
      List.of("beta", "standard", "read-only"),
      List.of("system", "system", "read-write"));

  private static final List<String> COMPONENT_FIELDS = List.of("name", "versions", "edition");

  private static final List<List<Object>> COMPONENT_ROWS = List.of(
      List.of("Neo4j Kernel", List.of("5.26.0", "5.26.1"), "community"));

  @BeforeEach
  void noReservationLeft() {
    // What queries of other tests abandoned is given back at any moment until then: the reservation read below is this test's own
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
  }

  @AfterEach
  void resetSettings() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
    GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.reset();
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "SHOW DATABASES YIELD * UNWIND range(1, 3) AS x RETURN x",
      "SHOW DATABASES YIELD name WITH name RETURN name",
      "SHOW DATABASES YIELD name MATCH (n) RETURN n",
      "SHOW DATABASES YIELD name, type UNWIND range(1, 3) AS a UNWIND range(1, 3) AS b RETURN name, a, b",
      "SHOW DATABASES WHERE name = 'beta' UNWIND [1, 2] AS x RETURN x",
      "SHOW DATABASES YIELD name CALL { UNWIND range(1, 3) AS x RETURN x } RETURN name, x",
      "SHOW DATABASES YIELD name ORDER BY name LIMIT 2 UNWIND range(1, 3) AS x RETURN x",
  })
  void aShowTailMadeOfOtherClausesIsRefused(final String query) {
    assertThatThrownBy(() -> ShowCommandTail.apply(database, query, DATABASE_FIELDS, DATABASE_ROWS, Map.of()))
        .isInstanceOf(CommandParsingException.class);
  }

  @Test
  void aTerminateTailMadeOfOtherClausesIsRefused() {
    assertThatThrownBy(() -> ShowCommandTail.apply(database, "TERMINATE TRANSACTIONS 'a' YIELD message UNWIND range(1, 3) AS x RETURN x",
        List.of("transactionId", "username", "message"), List.of(List.of("a", "root", "Transaction terminated.")), Map.of()))
        .isInstanceOf(CommandParsingException.class);
  }

  @Test
  void aShowTailKeepsTheClausesOfItsGrammar() {
    assertThat(apply("SHOW DATABASES YIELD name, type WHERE type = 'standard' RETURN name ORDER BY name DESC LIMIT 5").rows())
        .hasSize(2);
    assertThat(apply("SHOW DATABASES YIELD name AS db ORDER BY db SKIP 1 LIMIT 1 WHERE db <> 'zzz'").rows()).hasSize(1);
    assertThat(apply("SHOW DATABASES YIELD * WHERE access = 'read-write' AND name IN ['alpha', 'system']").rows()).hasSize(2);
    assertThat(apply("SHOW DATABASES WHERE name STARTS WITH 'al' OR name ENDS WITH 'ta'").rows()).hasSize(2);
    assertThat(apply("SHOW DATABASES YIELD name, type RETURN DISTINCT type").rows()).hasSize(2);
    assertThat(apply("SHOW DATABASES YIELD name RETURN count(name) AS total;").rows()).hasSize(1);
    // A keyword inside a bracket belongs to the expression it is written in
    assertThat(apply("SHOW DATABASES WHERE name IN [x IN range(0, 3) WHERE x > 5 | 'beta'] OR name = 'alpha' OR name = 'system'")
        .rows()).hasSize(2);
  }

  /**
   * A command that is not a SHOW is a CALL, which a query may follow with any of its clauses: Neo4j's own documentation of
   * {@code dbms.components} unwinds the versions it yields.
   */
  @Test
  void aCallTailKeepsTheClausesAFollowingQueryMayHold() {
    final ShowCommandTail.Table table = ShowCommandTail.apply(database,
        "CALL dbms.components() YIELD name, versions, edition UNWIND versions AS version RETURN name, version, edition",
        COMPONENT_FIELDS, COMPONENT_ROWS, Map.of());

    assertThat(table.fields()).containsExactly("name", "version", "edition");
    assertThat(table.rows()).hasSize(2);
    assertThat(table.rows().getFirst()).containsExactly("Neo4j Kernel", "5.26.0", "community");
  }

  @Test
  void theRowsOfATailAreBoundedByTheElementLimit() {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 100L);

    assertThat(call("CALL dbms.components() YIELD name UNWIND range(1, 50) AS x RETURN x").rows()).hasSize(50);

    assertThatThrownBy(() -> call("CALL dbms.components() YIELD name UNWIND range(1, 1000) AS x RETURN x"))
        .isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getKey());

    // Nested ranges multiply: each one is short, their product is what is buffered
    assertThatThrownBy(() -> call(
        "CALL dbms.components() YIELD name UNWIND range(1, 40) AS a UNWIND range(1, 40) AS b RETURN a, b"))
        .isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getKey());
  }

  @Test
  void theRowsOfATailAreChargedToTheHeapBudget() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1);

    assertThatThrownBy(() -> call("CALL dbms.components() YIELD name UNWIND range(1, 100000) AS x RETURN x, toString(x) AS s"))
        .isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());
    assertThat(QueryHeapBudget.getReservedBytes()).as("a refused tail gave its heap back").isZero();

    // What fits is answered, and the table handed over holds no reservation
    assertThat(call("CALL dbms.components() YIELD name UNWIND range(1, 100) AS x RETURN x").rows()).hasSize(100);
    assertThat(QueryHeapBudget.getReservedBytes()).as("the table handed over holds no reservation").isZero();
  }

  @Test
  void aCommandWithNothingToApplyAnswersItsTableUnchanged() {
    assertThat(ShowCommandTail.hasTail(null)).isFalse();
    assertThat(ShowCommandTail.hasTail("SHOW DATABASES")).isFalse();
    assertThat(ShowCommandTail.hasTail("SHOW DATABASES WHERE name = 'beta'")).isTrue();

    final ShowCommandTail.Table noDatabase = ShowCommandTail.apply(null, "SHOW DATABASES WHERE name = 'beta'", DATABASE_FIELDS,
        DATABASE_ROWS, Map.of());
    assertThat(noDatabase.fields()).isSameAs(DATABASE_FIELDS);
    assertThat(noDatabase.rows()).isSameAs(DATABASE_ROWS);

    final ShowCommandTail.Table noQuery = ShowCommandTail.apply(database, null, DATABASE_FIELDS, DATABASE_ROWS, Map.of());
    assertThat(noQuery.fields()).isSameAs(DATABASE_FIELDS);
    assertThat(noQuery.rows()).isSameAs(DATABASE_ROWS);

    final ShowCommandTail.Table noTail = apply("SHOW DATABASES");
    assertThat(noTail.fields()).isSameAs(DATABASE_FIELDS);
    assertThat(noTail.rows()).isSameAs(DATABASE_ROWS);
  }

  /** A handle that is not the engine's own database, as a client of the engine may hold, answers its tail all the same. */
  @Test
  void aTailIsAnsweredForADatabaseHandleThatIsNotTheEnginesOwn() {
    final BasicDatabase handle = handleOf(database);
    assertThat(handle).isNotInstanceOf(DatabaseInternal.class).isNotInstanceOf(Database.class);

    assertThat(ShowCommandTail.apply(handle, "SHOW DATABASES YIELD name, type WHERE type = 'standard' RETURN name", DATABASE_FIELDS,
        DATABASE_ROWS, Map.of()).rows()).hasSize(2);

    // The element cap applies to it too, read from the settings of the server as the handle gives no database to read them from
    GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.setValue(100L);

    assertThat(ShowCommandTail.apply(handle, "CALL dbms.components() YIELD name UNWIND range(1, 50) AS x RETURN x", COMPONENT_FIELDS,
        COMPONENT_ROWS, Map.of()).rows()).hasSize(50);

    assertThatThrownBy(() -> ShowCommandTail.apply(handle, "CALL dbms.components() YIELD name UNWIND range(1, 1000) AS x RETURN x",
        COMPONENT_FIELDS, COMPONENT_ROWS, Map.of()))
        .isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getKey());
  }

  /** A clause nested past what the stack of the thread can hold is a parse error of the client, never a raw stack overflow. */
  @Test
  void aTailNestedPastTheStackIsRefusedAsAParseError() throws InterruptedException {
    // Past what the guard of the nesting depth would stop first, so it is the stack that gives out
    database.getConfiguration().setValue(GlobalConfiguration.CYPHER_MAX_EXPRESSION_DEPTH, 1_000_000);

    final String tail = "WHERE " + "(".repeat(20_000) + "true" + ")".repeat(20_000);
    final Cypher25AntlrParser parser = new Cypher25AntlrParser(database);
    final AtomicReference<Throwable> outcome = new AtomicReference<>();

    final Thread thread = new Thread(null, () -> {
      try {
        parser.checkShowCommandYield(tail);
      } catch (final Throwable e) {
        outcome.set(e);
      }
    }, "show-tail-small-stack", 256 * 1024);
    thread.start();
    thread.join();

    // The message and the cause tell the stack that gave out from the guard of the nesting depth, which also says "too deeply"
    assertThat(outcome.get()).isInstanceOf(CommandParsingException.class).hasMessageContaining("stack exhausted")
        .hasCauseInstanceOf(StackOverflowError.class);
  }

  private static BasicDatabase handleOf(final Database target) {
    return (BasicDatabase) Proxy.newProxyInstance(BasicDatabase.class.getClassLoader(), new Class<?>[] { BasicDatabase.class },
        (proxy, method, args) -> {
          try {
            return method.invoke(target, args);
          } catch (final InvocationTargetException e) {
            throw e.getCause();
          }
        });
  }

  private ShowCommandTail.Table apply(final String query) {
    return ShowCommandTail.apply(database, query, DATABASE_FIELDS, DATABASE_ROWS, Map.of());
  }

  private ShowCommandTail.Table call(final String query) {
    return ShowCommandTail.apply(database, query, COMPONENT_FIELDS, COMPONENT_ROWS, Map.of());
  }

  /*
   * Regression for issue #7946: the YIELD/WHERE tail of a SHOW command was parsed and then dropped, so
   * SHOW DATABASES WHERE name = $dbName - the Neo4j driver's own multi-database bootstrap check - answered with every database
   * on the server whatever was bound to $dbName, and could never report that a database did not exist. The tail is applied by
   * ShowCommandTail, which hands the rows back to the openCypher engine, so what a predicate means here is what it means in a
   * query. These tests exercise it directly on a table of rows, which is what every SHOW command answered outside a query plan
   * produces.
   */
  private static final List<String> TAIL_FIELDS = List.of("name", "type", "access", "default");

  private static final List<List<Object>> TAIL_ROWS = List.of(
      List.of("pipeshub_test", "standard", "read-write", true),
      List.of("beer", "standard", "read-only", false),
      List.of("system", "system", "read-write", false));

  // Regression: #7946
  @Test
  void aWhereOnAParameterKeepsOnlyTheMatchingDatabase() {
    final ShowCommandTail.Table table = applyTail("SHOW DATABASES WHERE name = $dbName", Map.of("dbName", "beer"));

    assertThat(table.fields()).isEqualTo(TAIL_FIELDS);
    assertThat(table.rows()).hasSize(1);
    assertThat(table.rows().getFirst().getFirst()).isEqualTo("beer");
  }

  // Regression: #7946
  /**
   * The failure the issue is really about: the existence check must be able to answer "no".
   */
  @Test
  void aWhereThatMatchesNothingAnswersNothing() {
    final ShowCommandTail.Table table = applyTail("SHOW DATABASES WHERE name = $dbName",
        Map.of("dbName", "totally_bogus_never_created_xyz"));

    assertThat(table.fields()).isEqualTo(TAIL_FIELDS);
    assertThat(table.rows()).isEmpty();
  }

  // Regression: #7946
  @Test
  void aCommandWithNoTailIsLeftAlone() {
    final ShowCommandTail.Table table = applyTail("SHOW DATABASES", Map.of());

    assertThat(ShowCommandTail.hasTail("SHOW DATABASES")).isFalse();
    assertThat(table.fields()).isEqualTo(TAIL_FIELDS);
    assertThat(table.rows()).isEqualTo(TAIL_ROWS);
  }

  // Regression: #7946
  @Test
  void aWhereMayUseAnyOperatorTheEngineHas() {
    assertThat(applyTail("SHOW DATABASES WHERE name STARTS WITH 'pipes'", Map.of()).rows()).hasSize(1);
    assertThat(applyTail("SHOW DATABASES WHERE type <> 'system'", Map.of()).rows()).hasSize(2);
    assertThat(applyTail("SHOW DATABASES WHERE name IN ['beer', 'system']", Map.of()).rows()).hasSize(2);
    assertThat(applyTail("SHOW DATABASES WHERE `default`", Map.of()).rows()).hasSize(1);
  }

  // Regression: #7946
  @Test
  void aYieldProjectsTheColumnsItNames() {
    final ShowCommandTail.Table table = applyTail("SHOW DATABASES YIELD name, type", Map.of());

    assertThat(table.fields()).containsExactly("name", "type");
    assertThat(table.rows()).hasSize(3);
    assertThat(table.rows().getFirst()).containsExactly("pipeshub_test", "standard");
  }

  // Regression: #7946
  @Test
  void aYieldRenamesWithAs() {
    final ShowCommandTail.Table table = applyTail("SHOW DATABASES YIELD name AS db WHERE db = 'beer'", Map.of());

    assertThat(table.fields()).containsExactly("db");
    assertThat(table.rows()).hasSize(1);
    assertThat(table.rows().getFirst()).containsExactly("beer");
  }

  // Regression: #7946
  @Test
  void aYieldHonoursOrderBySkipAndLimit() {
    final ShowCommandTail.Table table = applyTail("SHOW DATABASES YIELD name ORDER BY name SKIP 1 LIMIT 1", Map.of());

    assertThat(table.rows()).hasSize(1);
    assertThat(table.rows().getFirst()).containsExactly("pipeshub_test");
  }

  // Regression: #7946
  @Test
  void aYieldMayBeFollowedByItsOwnReturn() {
    final ShowCommandTail.Table table = applyTail("SHOW DATABASES YIELD name, type RETURN count(name) AS total", Map.of());

    assertThat(table.fields()).containsExactly("total");
    assertThat(table.rows()).hasSize(1);
    assertThat(((Number) table.rows().getFirst().getFirst()).longValue()).isEqualTo(3L);
  }

  // Regression: #7946
  @Test
  void aYieldOfEverythingKeepsEveryColumn() {
    final ShowCommandTail.Table table = applyTail("SHOW DATABASES YIELD * WHERE name = 'system'", Map.of());

    assertThat(table.fields()).containsExactlyInAnyOrderElementsOf(TAIL_FIELDS);
    assertThat(table.rows()).hasSize(1);
  }

  // Regression: #7946
  /**
   * A {@code WHERE} that appears inside a value is a value: the tail is found with the openCypher lexer, not by
   * searching the text.
   */
  @Test
  void aWhereInsideAStringLiteralIsNotATail() {
    assertThat(ShowCommandTail.hasTail("SHOW DATABASES YIELD name WHERE name = 'where'")).isTrue();
    assertThat(ShowCommandTail.hasTail("CALL dbms.components()")).isFalse();
  }

  // Regression: #7946
  @Test
  void aReturnMayOrderAndLimitTheProjection() {
    final ShowCommandTail.Table table = applyTail("SHOW DATABASES YIELD name RETURN name ORDER BY name DESC LIMIT 2",
        Map.of());

    assertThat(table.fields()).containsExactly("name");
    assertThat(table.rows()).hasSize(2);
    assertThat(table.rows().getFirst()).containsExactly("system");
  }

  // Regression: #7946
  /**
   * A UNION is several commands, each with a tail of its own, and each answered separately by whoever produced its
   * rows - the shape Neo4j Desktop sends to read the schema. There is no single table for a trailing clause to
   * apply to, so the command is left exactly as it was answered before.
   */
  @Test
  void aUnionIsLeftAlone() {
    final String query = "CALL db.labels() YIELD label RETURN collect(label) AS result "
        + "UNION CALL db.propertyKeys() YIELD propertyKey RETURN collect(propertyKey) AS result";

    assertThat(ShowCommandTail.hasTail(query)).isFalse();
    assertThat(ShowCommandTail.apply(database, query, TAIL_FIELDS, TAIL_ROWS, Map.of()).rows()).isEqualTo(TAIL_ROWS);
  }

  // Regression: #7946
  /**
   * The rows reach the rewritten query as a parameter bound to a synthetic variable, and neither name may be one
   * the caller is already using: the parameter would be shadowed, and the variable would silently resolve to the
   * synthetic binding instead of failing as an unknown variable.
   */
  @Test
  void theSyntheticParameterAndVariableGiveWayToTheCallersOwn() {
    final ShowCommandTail.Table byParameter = ShowCommandTail.apply(database, "SHOW DATABASES WHERE name = $__showRows",
        TAIL_FIELDS, TAIL_ROWS, Map.of("__showRows", "beer"));
    assertThat(byParameter.rows()).hasSize(1);
    assertThat(byParameter.rows().getFirst().getFirst()).isEqualTo("beer");

    // A tail naming the row variable must not see the synthetic binding: it is an unknown variable, refused like any
    // other in a WHERE (it evaluated to null, matching no row, until the WHERE of a WITH was scope-checked). A tail that
    // reached the rows would have matched every one of them.
    assertThatThrownBy(() -> applyTail("SHOW DATABASES WHERE __showRow IS NOT NULL", Map.of()))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("UndefinedVariable");

    // Backticks quote the same name, so a collision written that way counts as one too.
    assertThatThrownBy(() -> applyTail("SHOW DATABASES WHERE `__showRow` IS NOT NULL", Map.of()))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("UndefinedVariable");
  }

  // Regression: #7946
  /**
   * A terminating semicolon is punctuation. Clients send it (the issue report's own repro does), and left in the
   * tail it would be spliced into the middle of the rewritten query, right before its RETURN.
   */
  @Test
  void aTerminatingSemicolonIsNotPartOfTheTail() {
    final ShowCommandTail.Table table = applyTail("SHOW DATABASES WHERE name = $dbName;", Map.of("dbName", "beer"));

    assertThat(table.fields()).isEqualTo(TAIL_FIELDS);
    assertThat(table.rows()).hasSize(1);
    assertThat(table.rows().getFirst().getFirst()).isEqualTo("beer");

    assertThat(applyTail("SHOW DATABASES YIELD name ORDER BY name;", Map.of()).rows()).hasSize(3);
  }

  // Regression: #7946
  /**
   * DISTINCT belongs to the clause, not to the item after it, so the column it projects is still called name.
   */
  @Test
  void aDistinctProjectionKeepsTheItemName() {
    assertThat(applyTail("SHOW DATABASES YIELD type RETURN DISTINCT type", Map.of()).fields()).containsExactly("type");

    // With no row to ask, the column list is the one derived from the query text - which is where DISTINCT would
    // otherwise have been read as part of the name.
    final ShowCommandTail.Table empty = applyTail("SHOW DATABASES YIELD name WHERE name = 'nope' RETURN DISTINCT name",
        Map.of());
    assertThat(empty.rows()).isEmpty();
    assertThat(empty.fields()).containsExactly("name");
  }

  // Regression: #7946
  /**
   * A tail that cannot be parsed is a client error, and reaches the client as one instead of being swallowed
   * along with the filtering it asked for.
   */
  @Test
  void aBrokenTailIsReported() {
    assertThatThrownBy(() -> applyTail("SHOW DATABASES WHERE name ==== 'beer'", Map.of()))
        .isInstanceOf(CommandParsingException.class);
  }

  private ShowCommandTail.Table applyTail(final String query, final Map<String, Object> parameters) {
    return ShowCommandTail.apply(database, query, TAIL_FIELDS, TAIL_ROWS, parameters);
  }

}
