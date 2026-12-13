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
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.UnknownFunctionException;
import com.arcadedb.exception.UnknownProcedureException;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for issue #13808: a namespaced function or a procedure that nothing answers, named in the body of an
 * {@code EXISTS}, {@code COUNT} or {@code COLLECT} subquery, is reported as the unknown name it is, and not as an update clause
 * the body does not hold. A name that resolves to a user-defined function, whose body may write (issue #6418), keeps the
 * refusal.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class CypherSubqueryUnknownNameTest extends TestHelper {
  private static final String UPDATE_CLAUSES = "cannot contain update clauses";

  @Test
  void anUnknownNamespacedFunctionInASubqueryBodyIsNamed() {
    assertUnknownFunction("RETURN EXISTS { MATCH (x) WHERE no.such.fn(1) = 1 } AS e", "no.such.fn");
    assertUnknownFunction("RETURN EXISTS { MATCH (x) WHERE apoc.math.abs(-1) = 1 } AS e", "apoc.math.abs");
    assertUnknownFunction("RETURN EXISTS { MATCH (x) WHERE text.zzz('a') = 'A' } AS e", "text.zzz");
    assertUnknownFunction("RETURN COUNT { MATCH (x) WHERE no.such.fn(1) = 1 } AS c", "no.such.fn");
    assertUnknownFunction("RETURN COLLECT { MATCH (x) WHERE no.such.fn(1) = 1 RETURN x } AS c", "no.such.fn");
    // the bare-pattern body, which has no statement of its own
    assertUnknownFunction("MATCH (n) RETURN EXISTS { (n)-->(x) WHERE no.such.fn(1) = 1 } AS e", "no.such.fn");
    assertUnknownFunction("MATCH (n) RETURN COUNT { (n)-->(x) WHERE no.such.fn(1) = 1 } AS c", "no.such.fn");
  }

  @Test
  void anUnknownProcedureInASubqueryBodyIsNamed() {
    assertUnknownProcedure("RETURN EXISTS { MATCH (x) CALL apoc.no.such.proc() } AS e", "apoc.no.such.proc");
    assertUnknownProcedure("RETURN COUNT { MATCH (x) CALL apoc.no.such.proc() } AS c", "apoc.no.such.proc");
    assertUnknownProcedure("RETURN COLLECT { MATCH (x) CALL apoc.no.such.proc() YIELD y RETURN y } AS c", "apoc.no.such.proc");
  }

  /** The body can sit where the top-level clauses do not show it: a nested subquery expression, a CALL { } body, a WHERE. */
  @Test
  void anUnknownNameInANestedSubqueryBodyIsNamed() {
    assertUnknownFunction("RETURN EXISTS { MATCH (x) WHERE EXISTS { MATCH (y) WHERE no.such.fn(1) = 1 } } AS e", "no.such.fn");
    assertUnknownFunction("CALL { RETURN COUNT { MATCH (x) WHERE no.such.fn(1) = 1 } AS c } RETURN c", "no.such.fn");
    assertUnknownFunction("MATCH (n) WHERE EXISTS { MATCH (x) WHERE no.such.fn(1) = 1 } RETURN n", "no.such.fn");
    assertUnknownProcedure("RETURN EXISTS { MATCH (x) WHERE EXISTS { MATCH (y) CALL apoc.no.such.proc() } } AS e",
        "apoc.no.such.proc");
  }

  /** The command path refuses the same statements the same way: it is the one that would otherwise run them. */
  @Test
  void theCommandPathNamesTheUnknownNameToo() {
    assertThatThrownBy(() -> database.command("opencypher", "RETURN EXISTS { MATCH (x) WHERE no.such.fn(1) = 1 } AS e"))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("Unknown function 'no.such.fn'")
        .hasMessageNotContaining(UPDATE_CLAUSES);
    assertThatThrownBy(() -> database.command("opencypher", "RETURN EXISTS { MATCH (x) CALL apoc.no.such.proc() } AS e"))
        .isInstanceOf(UnknownProcedureException.class).hasMessageContaining("apoc.no.such.proc");
  }

  /** A caller that analyzes before it executes (an HA follower, apoc.do.when) gets the same errors, not a wrapper of them. */
  @Test
  void analyzeNamesTheUnknownNameToo() {
    assertThatThrownBy(() -> database.getQueryEngine("opencypher").analyze("RETURN EXISTS { MATCH (x) WHERE no.such.fn(1) = 1 } AS e"))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("Unknown function 'no.such.fn'")
        .hasCauseInstanceOf(UnknownFunctionException.class);
    assertThatThrownBy(() -> database.getQueryEngine("opencypher").analyze("RETURN EXISTS { MATCH (x) CALL apoc.no.such.proc() } AS e"))
        .isInstanceOf(UnknownProcedureException.class).hasMessageContaining("Unknown procedure/function: apoc.no.such.proc");
  }

  /**
   * apoc.do.when analyzes the branch it runs: the unknown name of a subquery body in it is reported under OPTIONAL CALL too,
   * which is about a call that answers no row and not about a statement that names what does not exist.
   */
  @Test
  void anOptionalCallOfDoWhenNamesTheUnknownNameToo() {
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
        "WITH 1 AS n OPTIONAL CALL apoc.do.when(true, 'RETURN EXISTS { MATCH (x) CALL apoc.no.such.proc() } AS e', '') YIELD value RETURN value").hasNext()))
        .isInstanceOf(UnknownProcedureException.class).hasMessageContaining("apoc.no.such.proc");
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
        "WITH 1 AS n OPTIONAL CALL apoc.do.when(true, 'RETURN EXISTS { MATCH (x) WHERE no.such.fn(1) = 1 } AS e', '') YIELD value RETURN value").hasNext()))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("Unknown function 'no.such.fn'");
  }

  /**
   * The guard of issue #6418 is not loosened: a name that resolves to a user-defined function is still refused in the three
   * bodies, on the query and on the command path, and its body writes nothing.
   */
  @Test
  void aUserDefinedFunctionThatWritesIsStillRefusedInASubqueryBody() {
    database.command("sql", "CREATE DOCUMENT TYPE Issue13808Doc");
    database.command("sql", "DEFINE FUNCTION issue13808.write \"INSERT INTO Issue13808Doc SET a = 1\" LANGUAGE sql");
    database.transaction(() -> database.command("opencypher", "CREATE (:Issue13808Node)"));

    for (final String query : List.of(//
        "RETURN EXISTS { MATCH (x) WHERE issue13808.write() IS NOT NULL } AS e",//
        "RETURN COUNT { MATCH (x) WHERE issue13808.write() IS NOT NULL } AS c",//
        "RETURN COLLECT { MATCH (x) RETURN issue13808.write() } AS c",//
        "RETURN EXISTS { MATCH (x) CALL issue13808.write() } AS e",//
        "MATCH (n) RETURN EXISTS { (n)-->(x) WHERE issue13808.write() IS NOT NULL } AS e",//
        "RETURN EXISTS { MATCH (x) WHERE EXISTS { MATCH (y) WHERE issue13808.write() IS NOT NULL } } AS e")) {
      assertThatThrownBy(() -> database.query("opencypher", query)).as(query)
          .isInstanceOf(CommandParsingException.class).hasMessageContaining(UPDATE_CLAUSES);
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", query))).as(query)
          .isInstanceOf(CommandParsingException.class).hasMessageContaining(UPDATE_CLAUSES);
    }

    assertThat(database.countType("Issue13808Doc", false)).isZero();
  }

  /** A body that names an unknown function next to a function that resolves reports the unknown one. */
  @Test
  void anUnknownNameNextToAUserDefinedFunctionIsNamed() {
    database.command("sql", "DEFINE FUNCTION issue13808.one \"SELECT 1\" LANGUAGE sql");

    assertUnknownFunction("RETURN EXISTS { MATCH (x) WHERE issue13808.one() = no.such.fn(1) } AS e", "no.such.fn");
  }

  /** What was right stays as it is: a bare unknown name, and a body that does hold an update clause. */
  @Test
  void aBareUnknownNameAndARealUpdateClauseKeepTheirErrors() {
    assertThatThrownBy(() -> database.query("opencypher", "RETURN EXISTS { MATCH (x) WHERE nosuchfn(1) = 1 } AS e"))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("Unknown function 'nosuchfn'");

    for (final String query : List.of(//
        "RETURN EXISTS { MATCH (x) SET x.a = 1 } AS e",//
        "RETURN EXISTS { CREATE (x:Issue13808Created) } AS e",//
        "RETURN COUNT { MATCH (x) DELETE x } AS c",//
        "RETURN COUNT { MATCH (x) REMOVE x.a } AS c",//
        "RETURN COLLECT { MERGE (x:Issue13808Created) RETURN x } AS c",//
        "RETURN EXISTS { MATCH (x) FOREACH (i IN [1] | SET x.a = i) } AS e",//
        "RETURN EXISTS { MATCH (x) CALL { CREATE (y:Issue13808Created) } } AS e",//
        "RETURN EXISTS { MATCH (x) CALL merge.node(['Issue13808Created'], {name: 'X'}, {}) YIELD node } AS e",//
        // an update clause is the reason, whatever else the body names
        "RETURN EXISTS { MATCH (x) WHERE no.such.fn(1) = 1 SET x.a = 1 } AS e"))
      assertThatThrownBy(() -> database.query("opencypher", query)).as(query)
          .isInstanceOf(CommandParsingException.class).hasMessageContaining(UPDATE_CLAUSES);

    assertThat(database.getSchema().existsType("Issue13808Created")).isFalse();
  }

  /** A namespaced built-in in a body is no unknown name and no write. */
  @Test
  void aNamespacedBuiltInInASubqueryBodyRuns() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Issue13808Node)"));

    assertThat(database.query("opencypher", "RETURN EXISTS { MATCH (x) WHERE text.indexOf('abc', 'b') = 1 } AS e").next()
        .<Boolean>getProperty("e")).isTrue();
    assertThat(database.query("opencypher", "RETURN COUNT { MATCH (x) WHERE text.indexOf('abc', 'b') = 1 } AS c").next()
        .<Long>getProperty("c")).isEqualTo(1L);
  }

  private void assertUnknownFunction(final String query, final String name) {
    assertThatThrownBy(() -> database.query("opencypher", query)).as(query)
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("Unknown function '" + name + "'")
        .hasMessageNotContaining(UPDATE_CLAUSES).hasCauseInstanceOf(UnknownFunctionException.class);
  }

  private void assertUnknownProcedure(final String query, final String name) {
    assertThatThrownBy(() -> database.query("opencypher", query)).as(query)
        .isInstanceOf(UnknownProcedureException.class).hasMessageContaining("Unknown procedure/function: " + name)
        .hasMessageNotContaining(UPDATE_CLAUSES);
  }
}
