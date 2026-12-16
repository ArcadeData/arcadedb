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
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.opencypher.parser.ParserUtils;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A name no clause binds is refused with {@code UndefinedVariable} wherever it is written, instead of being read as null.
 */
class CypherUndefinedVariableTest {
  // Regression: #13889
  /**
   * A name no clause bound, in the list of an {@code UNWIND}, an inline property map of a {@code MATCH}, {@code MERGE} or pattern
   * predicate, or a {@code CALL} argument, was read as null instead of refused, so a typo answered an empty result, and a write
   * statement wrote with it.
   */
  @Nested
  class ClausePositions extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1, i: 5})-[:R {w: 1}]->(:A {id: 2}), (:B {id: 3})"));
    }

    @Test
    void theListOfAnUnwind() {
      undefined("UNWIND foo AS v RETURN v");
      undefined("UNWIND [1, foo + 1] AS v RETURN v");
      undefined("UNWIND [foo] AS v CREATE (:Z {v: v}) RETURN count(*) AS c");
      // nothing was written
      assertThat(longs("MATCH (z:Z) RETURN count(z) AS v")).containsExactly(0L);
    }

    @Test
    void theInlinePropertyMapOfAMatch() {
      undefined("MATCH (n:A {i: foo}) RETURN n.id");
      undefined("MATCH (n:A {i: foo}) SET n.touched = true RETURN count(n)");
      undefined("MATCH (n:A) OPTIONAL MATCH (n)-[r:R {w: foo}]->(m) RETURN n.id");
      undefined("MATCH (n:A)-[r:R {w: foo}]->(m) RETURN n.id");
      // the variables of the clause itself and of the earlier ones are in scope there
      assertThat(longs("MATCH (a:A)-[:R]->(b:A {id: a.id + 1}) RETURN b.id AS v")).containsExactly(2L);
      assertThat(longs("MATCH (a:A {id: 1}) MATCH (b:A {id: a.id + 1}) RETURN b.id AS v")).containsExactly(2L);
    }

    @Test
    void theInlinePropertyMapInsideAQuantifiedPathPattern() {
      undefined("MATCH (s) ((a)-[:R {w: foo}]->(b)){1,2} (t) RETURN t");
      undefined("MATCH (s) ((a {i: foo})-[:R]->(b)){1,2} (t) RETURN t");
      undefined("MATCH (s) ((a)-[:R]->(b {id: foo})){1,2} (t) RETURN t");
      undefined("MATCH (n:A) WHERE EXISTS { (n) ((a)-[:R {w: foo}]->(b)){1,2} (t) } RETURN n.id");
      // the names of the rest of the pattern and of the earlier clauses are in scope there
      assertThat(longs("MATCH (s:A {id: 1}) ((a)-[:R {w: s.id}]->(b)){1,2} (t) RETURN t.id AS v")).containsExactly(2L);
      assertThat(longs("MATCH (n:A {id: 1}) MATCH (s) ((a {id: n.id})-[:R]->(b)){1,2} (t) RETURN t.id AS v")).containsExactly(2L);
      // and so are the variables of the group itself
      assertThatCode(() -> database.query("opencypher", "MATCH (s) ((a)-[:R {w: a.id}]->(b)){1,2} (t) RETURN t").close())
          .doesNotThrowAnyException();
    }

    @Test
    void theInlinePropertyMapOfAPatternPredicateOrASubqueryBody() {
      undefined("MATCH (n:A) WHERE NOT (n)-[:R {w: foo}]->() RETURN n.id");
      undefined("MATCH (n:A) WHERE EXISTS { (n)-->(m {i: foo}) } RETURN n.id");
      undefined("MATCH (n:A) RETURN COUNT { (n)-->(m {i: foo}) } AS c");
      assertThat(longs("MATCH (n:A) WHERE (n)-[:R {w: n.i - 4}]->() RETURN n.id AS v")).containsExactly(1L);
    }

    @Test
    void theInlinePropertyMapOfAMerge() {
      undefined("MATCH (n:A) MERGE (m:X {a: foo})");
      undefined("MERGE (a:X)-[:T {w: foo}]->(b:X)");
      undefined("MERGE (a:X {k: 1})-[:T]->(b:X {k: foo.k})");
      undefined("MATCH (n:A) CALL { MERGE (m:X {a: n.id}) RETURN m } RETURN m", "n");
      // nothing was written
      assertThat(database.getSchema().existsType("X")).isFalse();

      // the names the MERGE pattern binds itself are in scope there, as in Neo4j's Cypher 5 (issue #13996)
      database.transaction(() -> database.command("opencypher", "MERGE (a:X {k: 1})-[:T {w: a.k}]->(b:X {k: a.k + 1})"));
      assertThat(longs("MATCH (:X)-[t:T]->(b:X) RETURN b.k * 10 + t.w AS v")).containsExactly(21L);
    }

    @Test
    void theArgumentsAndTheYieldWhereOfACall() {
      undefined("CALL db.labels() YIELD label WHERE label = foo RETURN label");
      undefined("WITH 1 AS x CALL db.labels() YIELD label WHERE label = foo RETURN label");
      undefined("CALL algo.bfs(foo)");
      undefined("MATCH (a:A {id: 1}) CALL algo.bfs(foo) YIELD node RETURN node");
      assertThat(database.query("opencypher", "CALL db.labels() YIELD label WHERE label = 'A' RETURN label").stream().count()).isEqualTo(1L);
    }

    @Test
    void anOuterVariableACallBodyDidNotImport() {
      undefined("MATCH (n:A) CALL { MATCH (m {id: n.id}) RETURN m } RETURN n.id", "n");
      assertThat(longs("MATCH (n:A) CALL (n) { MATCH (m {id: n.id}) RETURN m } RETURN m.id AS v ORDER BY v")).containsExactly(1L, 2L);
    }

    private void undefined(final String query) {
      undefined(query, "foo");
    }

    private void undefined(final String query, final String name) {
      assertThatThrownBy(() -> database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query, Map.of())) {
          rs.stream().count();
        }
      })).hasMessageContaining("UndefinedVariable").hasMessageContaining("'" + name + "'");
    }

    private List<Long> longs(final String query) {
      try (final ResultSet rs = database.query("opencypher", query, Map.of())) {
        return rs.stream().map(row -> row.<Number>getProperty("v").longValue()).toList();
      }
    }
  }

  // Regression: #13996
  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/13996: an undefined variable in the inline property values of a
   * MERGE pattern, in a {@code $(expr)} label of a CREATE or MERGE pattern, or in {@code SET n:$(expr)} is refused before the
   * statement runs, as it already was in a CREATE property value, in {@code SET n.p = expr} and in {@code REMOVE n:$(expr)}. When
   * the expression did not read the name at run time ({@code coalesce(1, missing)}) the statement used to run and write.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class WriteClauses extends TestHelper {
    private List<Result> rows(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.stream().toList();
      }
    }

    private void write(final String command) {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", command)) {
          rs.stream().toList();
        }
      });
    }

    @Test
    void anUndefinedVariableInAWriteClauseIsRefusedBeforeItRuns() {
      for (final String command : List.of(
          "MERGE (n:WSV1 {p: coalesce(1, missing)})",
          "MERGE (a:WSV1)-[:WSVR {w: coalesce(1, missing)}]->(b:WSV1)",
          "CREATE (n:$(coalesce('WSV1', missing)))",
          "MERGE (n:$(coalesce('WSV1', missing)))",
          "CREATE (n) SET n:$(coalesce('WSV1', missing))",
          "MERGE (n:WSV2) ON CREATE SET n:$(coalesce('WSV1', missing))",
          "UNWIND [1] AS i FOREACH (x IN [1] | MERGE (n:WSV1 {p: coalesce(1, missing)}))"))
        assertThatThrownBy(() -> write(command)).as(command).isInstanceOf(CommandSemanticException.class)
            .hasMessageContaining("UndefinedVariable: Variable 'missing' not defined");

      // nothing was written
      assertThat(database.getSchema().existsType("WSV1")).isFalse();
      assertThat(database.getSchema().existsType("WSV2")).isFalse();
    }

    /** The names in scope keep working, the variables the MERGE pattern itself binds included. */
    @Test
    void theNamesInScopeAreAccepted() {
      write("UNWIND ['WSV1'] AS t MERGE (n:$(t) {p: 1})");
      write("UNWIND ['WSV1'] AS t CREATE (n:$(t) {p: 2}) SET n:$(t + 'X')");
      write("UNWIND [3] AS v MERGE (a:WSV1 {p: v})-[:WSVR {w: v}]->(b:WSV1 {p: a.p + 1})");
      write("UNWIND ['WSV1'] AS t FOREACH (x IN [5] | MERGE (n:$(t) {p: x}))");

      assertThat(rows("MATCH (n:WSV1) RETURN n.p AS p ORDER BY p")).extracting(r -> ((Number) r.getProperty("p")).intValue())
          .containsExactly(1, 2, 3, 4, 5);
      assertThat(rows("MATCH (n:WSV1X) RETURN n")).hasSize(1);
      assertThat(rows("MATCH ()-[r:WSVR]->() RETURN r.w AS w")).hasSize(1);
    }
  }

  // Regression: #14042
  /**
   * Issue #14042: the variable of a property in the ON / REQUIRE list of CREATE INDEX and CREATE CONSTRAINT has to be the one the FOR pattern declares, as in Neo4j
   * 5.26.33 (every statement below was run there first): another variable is not defined.
   */
  @Nested
  class DdlPropertyVariables extends TestHelper {
    private static final String VECTOR_OPTIONS = "OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'COSINE'}}";

    @Test
    void aPropertyOfAnotherVariableIsRefused() {
      for (final String statement : new String[] { "CREATE INDEX FOR (n:DVX) ON (x.p)", "CREATE INDEX FOR (n:DVX) ON (x.p, n.q)", "CREATE INDEX FOR (n:DVX) ON (n.p, x.q)",
          "CREATE INDEX FOR ()-[r:DVXR]-() ON (x.p)", "CREATE CONSTRAINT FOR (n:DVX) REQUIRE x.u IS UNIQUE", "CREATE CONSTRAINT FOR (n:DVX) REQUIRE (n.a, x.b) IS UNIQUE",
          "CREATE CONSTRAINT FOR ()-[r:DVXR]-() REQUIRE x.k IS UNIQUE", "CREATE FULLTEXT INDEX FOR (n:DVX) ON EACH [x.s]", "CREATE TEXT INDEX FOR (n:DVX) ON (x.s)",
          "CREATE RANGE INDEX FOR (n:DVX) ON (x.p)", "CREATE POINT INDEX FOR (n:DVX) ON (x.p)", "CREATE CONSTRAINT FOR (n:DVX) REQUIRE x.u IS NOT NULL",
          "CREATE CONSTRAINT FOR ()-[r:DVXR]-() REQUIRE (r.a, x.b) IS UNIQUE", "CREATE FULLTEXT INDEX FOR (n:DVX) ON EACH [n.s, x.t]",
          "CREATE FULLTEXT INDEX FOR ()-[r:DVXR]-() ON EACH [x.s]", "CREATE VECTOR INDEX dvxVector FOR (n:DVX) ON (x.v) " + VECTOR_OPTIONS,
          "CREATE VECTOR INDEX dvxVector FOR (n:DVX) ON x.v " + VECTOR_OPTIONS,
          "CREATE VECTOR INDEX dvxrVector FOR ()-[r:DVXR]-() ON (x.v) " + VECTOR_OPTIONS })
        assertThatThrownBy(() -> run(statement)).as(statement).hasMessageContaining("Variable `x` not defined");
      assertThat(database.getSchema().existsType("DVX")).isFalse();
      assertThat(database.getSchema().existsType("DVXR")).isFalse();
    }

    @Test
    void thePatternVariableAnyNameOrQuotedIsAccepted() {
      run("CREATE INDEX FOR (n:DVX) ON (n.p)");
      run("CREATE INDEX FOR (m:DVX) ON (m.q, m.r)");
      run("CREATE INDEX FOR (`odd name`:DVX) ON (`odd name`.s)");
      run("CREATE CONSTRAINT FOR (n:DVX) REQUIRE n.u IS UNIQUE");
      run("CREATE FULLTEXT INDEX FOR (n:DVX) ON EACH [n.t, n.v]");
      run("CREATE VECTOR INDEX dvxVector FOR (n:DVX) ON (n.e) " + VECTOR_OPTIONS);
      assertThat(database.getSchema().existsType("DVX")).isTrue();
      assertThat(database.getSchema().existsIndex("dvxVector")).isTrue();
    }

    @Test
    void theRelationshipPatternVariableIsAccepted() {
      run("CREATE INDEX FOR ()-[r:DVXR]-() ON (r.p)");
      run("CREATE INDEX FOR ()-[`odd rel`:DVXR]-() ON (`odd rel`.q, `odd rel`.s)");
      run("CREATE CONSTRAINT FOR ()-[`odd rel`:DVXR]-() REQUIRE `odd rel`.k IS UNIQUE");
      run("CREATE FULLTEXT INDEX FOR ()-[r:DVXR]-() ON EACH [r.t]");
      assertThat(database.getSchema().existsType("DVXR")).isTrue();
      assertThat(database.getSchema().getType("DVXR").getIndexesByProperties("k")).isNotEmpty();
    }

    /** A backticked name is the same variable as the bare one: {@code `n`} declares {@code n}. */
    @Test
    void aQuotedVariableIsTheSameAsTheBareOne() {
      run("CREATE INDEX FOR (`n`:DVX) ON (n.p)");
      run("CREATE CONSTRAINT FOR (n:DVX) REQUIRE `n`.u IS UNIQUE");
      run("CREATE CONSTRAINT FOR (`odd name`:DVX) REQUIRE (`odd name`.a, `odd name`.b) IS UNIQUE");
      assertThat(database.getSchema().getType("DVX").getIndexesByProperties("p")).isNotEmpty();
      assertThat(database.getSchema().getType("DVX").getIndexesByProperties("u")).isNotEmpty();
      assertThat(database.getSchema().getType("DVX").getIndexesByProperties("a", "b")).isNotEmpty();
    }

    private void run(final String statement) {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", statement, Map.of())) {
          rs.hasNext();
        }
      });
    }
  }

  // Regression: #13723
  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/13723: a backtick-quoted name that is not a variable in scope
   * is refused like an unquoted one ({@code Variable `no such` not defined} in Neo4j) whatever characters it holds. The scope check
   * used to skip every name {@code CypherSemanticValidator.isValidVariableName} refuses (letters, digits and "_" only: a guard for
   * names the parser made out of raw expression text), which is what a quoted name with a space, a dash or a brace is, so such a
   * reference read null.
   */
  @Nested
  class QuotedNames extends TestHelper {
    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("T");
      database.getSchema().createEdgeType("R");
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:T {name: 'a'})-[:R {w: 1}]->(:T {name: 'b'})");
      });
    }

    private List<Result> rows(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.stream().toList();
      }
    }

    private void write(final String command) {
      try (final ResultSet rs = database.command("opencypher", command)) {
        rs.stream().toList();
      }
    }

    private void assertUndefined(final String query, final String name) {
      assertThatThrownBy(() -> rows(query)).as(query).isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable: Variable '" + name + "' not defined");
    }

    /** The statements of the issue. */
    @Test
    void anUndefinedQuotedNameIsRefused() {
      assertUndefined("MATCH (n:T) RETURN n.name AS name ORDER BY `no such`", "no such");
      assertUndefined("MATCH (n:T) RETURN n ORDER BY `no such` SKIP 0 LIMIT 5", "no such");
      assertUndefined("MATCH (n:T) WITH n ORDER BY `no such` RETURN n.name AS name", "no such");
      assertUndefined("MATCH (n:T) RETURN n.name AS name, `no such` AS x", "no such");
      assertUndefined("MATCH (n:T) WHERE `no such` = 1 RETURN n.name AS name", "no such");
      assertUndefined("MATCH (n:T) RETURN n.name AS `my col` ORDER BY `other col` DESC", "other col");
    }

    /** The variable of a property read is a reference too. */
    @Test
    void anUndefinedQuotedVariableOfAPropertyReadIsRefused() {
      assertUndefined("MATCH (n:T) RETURN n.name AS name ORDER BY `no such`.name", "no such");
      assertUndefined("MATCH (n:T) RETURN `no such`.name AS x", "no such");
      assertUndefined("MATCH (n:T) WHERE `no such`.name = 'a' RETURN n.name AS name", "no such");
      // what Spring Data Neo4j sends for a sort property it does not allow (RepositoryIT$Find.shouldFailForNonPropertyInSpel)
      assertUndefined("MATCH (n:T) RETURN n ORDER BY ```1 UNION MATCH (u:T) RETURN {name: u`.`name} AS n ORDER BY toString``(id(u))` ASC"
          + " SKIP 0 LIMIT 10", "`1 UNION MATCH (u:T) RETURN {name: u");
    }

    /** Characters other than a space: a dash, a brace, an escaped backtick, a keyword. */
    @Test
    void whateverTheQuotedNameHolds() {
      assertUndefined("MATCH (n:T) RETURN n.name AS name ORDER BY `no-such`", "no-such");
      assertUndefined("MATCH (n:T) RETURN n.name AS name ORDER BY `no{such}`", "no{such}");
      assertUndefined("MATCH (n:T) RETURN n.name AS name ORDER BY `no``such`", "no`such");
      assertUndefined("MATCH (n:T) RETURN n.name AS name ORDER BY `match`", "match");
    }

    /** A dot inside the quotes is part of the name: `no.such` is one variable, not the property such of a variable no. */
    @Test
    void anUndefinedQuotedNameWithADotIsRefused() {
      assertUndefined("MATCH (n:T) RETURN n.name AS name ORDER BY `no.such`", "no.such");
      assertUndefined("MATCH (n:T) RETURN n.name AS name, `no.such` AS x", "no.such");
      assertUndefined("MATCH (n:T) WHERE `no.such` = 1 RETURN n.name AS name", "no.such");
      assertUndefined("MATCH (n:T) RETURN `no.such`.name AS x", "no.such");
      assertUndefined("MATCH (n:T) RETURN `n.name` AS x", "n.name");
      // the dotted name in scope is found, and is not the property it spells
      assertThat(rows("MATCH (n:T) WITH n.name AS `n.name` RETURN `n.name` AS x ORDER BY `n.name`")).extracting(r -> r.getProperty("x"))
          .containsExactly("a", "b");
    }

    /** The receiver of a map projection and its shorthand element ({@code n {v}}) read a variable each. */
    @Test
    void anUndefinedQuotedNameOfAMapProjectionIsRefused() {
      assertUndefined("MATCH (n:T) RETURN `no such` {.name} AS m", "no such");
      assertUndefined("MATCH (n:T) RETURN n {.name, `no such`} AS m", "no such");
      assertUndefined("MATCH (n:T) RETURN n {.name, k: `no such`} AS m", "no such");
      assertThat(rows("MATCH (`a b`:T) WITH `a b`, 1 AS `c d` RETURN `a b` {.name, `c d`} AS m ORDER BY m.name"))
          .extracting(r -> r.<Map<String, Object>>getProperty("m").get("c d")).containsExactly(1L, 1L);
    }

    /** The target of SET, REMOVE and DELETE is a reference: an undefined one used to write nothing and answer no error. */
    @Test
    void anUndefinedQuotedTargetOfAWritingClauseIsRefused() {
      for (final String command : List.of(
          "MATCH (n:T) SET `no such`.z = 1",
          "MATCH (n:T) SET (`no such`).z = 1",
          "MATCH (n:T) SET `no such`.a.b = 1",
          "MATCH (n:T) SET `no such`['z'] = 1",
          "MATCH (n:T) SET `no such` = {z: 1}",
          "MATCH (n:T) SET `no such` += {z: 1}",
          "MATCH (n:T) SET `no such`:L",
          "MATCH (n:T) SET `no such` IS L",
          "MATCH (n:T) SET n.z = `no such`",
          "MATCH (n:T) REMOVE `no such`.name",
          "MATCH (n:T) REMOVE (`no such`).name",
          "MATCH (n:T) REMOVE `no such`.a.b",
          "MATCH (n:T) REMOVE `no such`['name']",
          "MATCH (n:T) REMOVE `no such`:T",
          "MATCH (n:T) REMOVE `no such` IS T",
          "MATCH (n:T) DELETE `no such`",
          "MATCH (n:T) DETACH DELETE `no such`"))
        assertThatThrownBy(() -> database.transaction(() -> write(command))).as(command).isInstanceOf(CommandSemanticException.class)
            .hasMessageContaining("UndefinedVariable: Variable 'no such' not defined");
      // nothing was written
      assertThat(rows("MATCH (n:T) WHERE n.z IS NOT NULL OR n.name IS NULL RETURN n")).isEmpty();
    }

    /** The import list of a CALL subquery and the variables of a pattern predicate read the outer scope. */
    @Test
    void anUndefinedQuotedNameOfASubqueryImportOrAPatternPredicateIsRefused() {
      assertUndefined("MATCH (n:T) CALL (`no such`) { RETURN 1 AS x } RETURN x", "no such");
      assertUndefined("MATCH (n:T) CALL (n, `no such`) { RETURN n.name AS x } RETURN x", "no such");
      assertUndefined("MATCH (n:T) WHERE (n)-[]->(`no such`) RETURN n.name AS name", "no such");
      assertUndefined("MATCH (n:T) WHERE (n)-[`no such`]->() RETURN n.name AS name", "no such");
      assertUndefined("MATCH (n:T) WHERE (`no such`)-[]->(n) RETURN n.name AS name", "no such");
      assertThat(rows("MATCH (`a b`:T), (`c d`:T) WHERE (`a b`)-[]->(`c d`) RETURN `a b`.name AS x")).extracting(r -> r.getProperty("x"))
          .containsExactly("a");
    }

    /**
     * A variable of the outer query that a CALL subquery did not import may not be bound again by a CREATE of the body. The check
     * skipped a quoted name with a space, so the body created a node of its own under the name.
     */
    @Test
    void aQuotedOuterNameNotImportedIsNotBoundAgainInTheSubquery() {
      final String command = "MATCH (`a b`:T) CALL () { CREATE (`a b`)-[:R]->(:X) RETURN 1 AS ok } RETURN ok";
      assertThatThrownBy(() -> database.transaction(() -> write(command))).isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable: Variable 'a b' not defined");
      assertThatThrownBy(() -> database.transaction(() -> write(command.replace("`a b`", "ab"))))
          .isInstanceOf(CommandSemanticException.class).hasMessageContaining("UndefinedVariable: Variable 'ab' not defined");
      assertThat(database.getSchema().existsType("X")).isFalse();
    }

    /** The targets of the writing clauses that are in scope keep working, parenthesised and chained ones too. */
    @Test
    void aQuotedTargetInScopeIsWritten() {
      database.transaction(() -> {
        write("MATCH (`a b`:T) SET (`a b`).z = 1, `a b`['y'] = 2, `a b` += {w: 3}, `a b`:L");
        write("MATCH (`a b`:T) REMOVE (`a b`).z, `a b`['y']");
      });
      assertThat(rows("MATCH (n:L) WHERE n.w = 3 AND n.z IS NULL AND n.y IS NULL RETURN n")).hasSize(2);
      database.transaction(() -> write("MATCH (`a b`:T) REMOVE `a b`:L"));
      assertThat(rows("MATCH (n:L) RETURN n")).isEmpty();
    }

    /** The unquoted spellings were refused before, and still are. */
    @Test
    void theUnquotedSpellingsAreStillRefused() {
      assertUndefined("MATCH (n:T) RETURN n.name AS name ORDER BY nosuch", "nosuch");
      assertUndefined("MATCH (n:T) RETURN n.name AS name ORDER BY `nosuch`", "nosuch");
    }

    /** A quoted name that is in scope keeps working: the scope holds the unquoted names of the definitions. */
    @Test
    void aQuotedNameInScopeIsFound() {
      assertThat(rows("MATCH (`my n`:T) RETURN `my n`.name AS x ORDER BY x")).extracting(r -> r.getProperty("x"))
          .containsExactly("a", "b");
      assertThat(rows("MATCH (n:T) WITH n AS `my var` RETURN `my var`.name AS x ORDER BY x")).extracting(r -> r.getProperty("x"))
          .containsExactly("a", "b");
      assertThat(rows("MATCH (n:T) WITH n.name AS `my var` RETURN `my var` ORDER BY `my var` DESC"))
          .extracting(r -> r.getProperty("my var")).containsExactly("b", "a");
      assertThat(rows("MATCH (n:T) RETURN n.name AS `my col` ORDER BY `my col` DESC")).extracting(r -> r.getProperty("my col"))
          .containsExactly("b", "a");
      assertThat(rows("MATCH (n:T) WITH n.name AS `my-col` RETURN `my-col` + 'x' AS y ORDER BY `my-col`"))
          .extracting(r -> r.getProperty("y")).containsExactly("ax", "bx");
      assertThat(rows("UNWIND [1, 2] AS `a b` RETURN `a b` * 2 AS x ORDER BY `a b`")).extracting(r -> ((Number) r.getProperty("x")).intValue())
          .containsExactly(2, 4);
      assertThat(rows("MATCH (n:T) WHERE n.name = 'a' RETURN n.name AS name ORDER BY `n`.name")).hasSize(1);
    }

    /**
     * Every way a quoted name gets bound is a name the lookup has to find: a list comprehension, a quantifier, a reduce, a pattern
     * comprehension, a path, a relationship, UNWIND, WITH *, a subquery import, EXISTS and COUNT subqueries, a map projection, a
     * label check, CASE, a procedure YIELD alias, operators over the names. All of them are valid in Neo4j (checked on 5.26).
     */
    @Test
    void aQuotedNameBoundByAnyFormIsFound() {
      for (final String query : List.of(
          "RETURN [`a b` IN [1, 2] | `a b` * 2] AS x",
          "RETURN [`a b` IN [1, 2] WHERE `a b` > 1] AS x",
          "RETURN all(`a b` IN [1, 2] WHERE `a b` > 0) AS x",
          "RETURN reduce(`s t` = 0, `a b` IN [1, 2] | `s t` + `a b`) AS x",
          "MATCH (n:T) RETURN [(`n x`:T)-[]->(`m y`) | `m y`.name] AS x LIMIT 1",
          "MATCH (n:T) RETURN [(n)-[`r 1`]->(`m y`) | `r 1`] AS x LIMIT 1",
          "MATCH `p q` = (:T)-[]->(:T) RETURN length(`p q`) AS x",
          "MATCH (:T)-[`r 1`]->(:T) RETURN `r 1` AS x",
          "UNWIND [1, 2] AS `a b` WITH `a b` RETURN `a b` AS x",
          "UNWIND [1, 2] AS `a b` WITH * RETURN `a b` AS x",
          "MATCH (n:T) WITH n AS `my n` WHERE `my n`.name = 'a' RETURN `my n`.name AS x",
          "MATCH (`a b`:T) CALL (`a b`) { RETURN `a b`.name AS nm } RETURN nm",
          "MATCH (`a b`:T) CALL { WITH `a b` RETURN `a b`.name AS nm } RETURN nm",
          "MATCH (`a b`:T) WHERE EXISTS { MATCH (`a b`)-[]->(`c d`) WHERE `c d`.name = 'b' } RETURN `a b`.name AS nm",
          "MATCH (`a b`:T) RETURN COUNT { (`a b`)-[]->() } AS c",
          "MATCH (`a b`:T) RETURN `a b` {.name, k: 1} AS m LIMIT 1",
          "MATCH (`a b`:T) RETURN `a b`:T AS l LIMIT 1",
          "MATCH (`a b`:T) RETURN CASE WHEN `a b`.name = 'a' THEN 1 ELSE 2 END AS x ORDER BY x",
          "CALL db.labels() YIELD label AS `l m` RETURN `l m` ORDER BY `l m`",
          "WITH 1 AS `a b`, 2 AS `c d` RETURN `a b` + `c d` AS s",
          "WITH 1 AS `a b` RETURN CASE `a b` WHEN 1 THEN 'one' ELSE 'other' END AS s",
          "WITH {k: 1} AS `m n` RETURN `m n`.k AS k, `m n`['k'] AS k2",
          "WITH [1, 2, 3] AS `l s` RETURN `l s`[0] AS f, `l s`[1..] AS t, size(`l s`) AS n",
          "WITH 1 AS `a b` RETURN `a b` IS NULL AS x, `a b` IN [1] AS y, NOT `a b` = 2 AS z",
          "WITH 'a' AS `a b` MATCH (n:T {name: `a b`}) RETURN n.name AS x",
          "WITH 1 AS `a b` UNWIND range(1, `a b`) AS i RETURN i",
          "WITH 1 AS `a``b` RETURN `a``b` AS x"))
        assertThat(rows(query)).as(query).isNotEmpty();
    }

    /** A quoted YIELD name or alias is the unquoted name, in scope and as the result column, as any other alias is. */
    @Test
    void aQuotedYieldAliasNamesTheColumnWithoutItsBackticks() {
      final List<Result> aliased = rows("CALL db.labels() YIELD label AS `l m` RETURN `l m` ORDER BY `l m`");
      assertThat(aliased).isNotEmpty();
      assertThat(aliased.getFirst().getPropertyNames()).containsExactly("l m");
      assertThat(aliased).extracting(r -> r.<String>getProperty("l m")).contains("T");

      final List<Result> standalone = rows("CALL db.labels() YIELD label AS `l m`");
      assertThat(standalone.getFirst().getPropertyNames()).containsExactly("l m");

      final List<Result> quotedField = rows("CALL db.labels() YIELD `label` RETURN label ORDER BY label");
      assertThat(quotedField.getFirst().getPropertyNames()).containsExactly("label");
      assertThat(quotedField).extracting(r -> r.<String>getProperty("label")).contains("T");
    }

    /** The writing clauses bind and read quoted names too. */
    @Test
    void aQuotedNameOfAWritingClauseIsFound() {
      database.transaction(() -> {
        write("FOREACH (`x y` IN [1, 2] | CREATE (:F {v: `x y`}))");
        write("MERGE (`a b`:M {k: 1}) ON CREATE SET `a b`.c = 1 RETURN `a b`.c AS x");
        write("MATCH (`a b`:T) SET `a b`.z = 1 RETURN `a b`.z AS x");
        write("MATCH (`a b`:F) DELETE `a b`");
      });
      assertThat(database.countType("F", false)).isZero();
      assertThat(database.countType("M", false)).isEqualTo(1);
    }

    /** What counts as one quoted identifier: the whole text, with every inner backtick doubled. */
    @Test
    void isQuotedIdentifierAcceptsOnlyOneWholeQuotedName() {
      assertThat(ParserUtils.isQuotedIdentifier("`no such`")).isTrue();
      assertThat(ParserUtils.isQuotedIdentifier("`a``b`")).isTrue();
      assertThat(ParserUtils.isQuotedIdentifier("`a`")).isTrue();
      assertThat(ParserUtils.isQuotedIdentifier("`a` + `b`")).isFalse();
      assertThat(ParserUtils.isQuotedIdentifier("`a`.`b`")).isFalse();
      assertThat(ParserUtils.isQuotedIdentifier("`a`b`")).isFalse();
      assertThat(ParserUtils.isQuotedIdentifier("``")).isFalse();
      assertThat(ParserUtils.isQuotedIdentifier("a")).isFalse();
      assertThat(ParserUtils.isQuotedIdentifier("`a")).isFalse();
      assertThat(ParserUtils.isQuotedIdentifier(null)).isFalse();
    }
  }

  // Regression: #14160
  /**
   * Regression tests for issue #14160: an undefined variable whose name has an upper-case keyword ({@code IN}, {@code AS},
   * {@code IS}, {@code OR}, {@code AND}, {@code NOT}, {@code XOR}, {@code WHERE}) between two lower-case letters, such as
   * {@code fooINbar} or {@code xANDy}, was not refused: it read null, the statement succeeded and a predicate on it filtered every
   * row out. The scope check skipped every name shaped like a keyword glued between two words, a heuristic meant for names the AST
   * builder makes out of the text of an expression. Neo4j answers {@code Variable ... not defined} for all of them.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class KeywordShapedNames extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1})").close());
    }

    @Test
    void anUndefinedKeywordShapedNameIsRefusedInAProjection() {
      assertUndefined("RETURN fooINbar AS x", "fooINbar");
      assertUndefined("RETURN xANDy AS x", "xANDy");
      assertUndefined("RETURN aISb AS x", "aISb");
      assertUndefined("RETURN theORthat AS x", "theORthat");
      assertUndefined("RETURN aXORb AS x", "aXORb");
      assertUndefined("RETURN aNOTb AS x", "aNOTb");
      assertUndefined("RETURN aWHEREb AS x", "aWHEREb");
      assertUndefined("MATCH (n:P) RETURN n.id AS i, fooINbar AS x", "fooINbar");
      assertUndefined("MATCH (n:P) RETURN [fooINbar] AS x", "fooINbar");
      assertUndefined("MATCH (n:P) RETURN fooNOTbar.id AS x", "fooNOTbar");
    }

    @Test
    void anUndefinedKeywordShapedNameIsRefusedInAPredicate() {
      assertUndefined("MATCH (n:P) WHERE fooINbar = 1 RETURN n", "fooINbar");
      assertUndefined("MATCH (n:P) WHERE n.id IN fooINbar RETURN n", "fooINbar");
      assertUndefined("MATCH (n:P) WHERE n.id = 1 AND xANDy RETURN n", "xANDy");
      assertUndefined("MATCH (n:P) WITH n WHERE fooINbar = 1 RETURN n", "fooINbar");
    }

    @Test
    void anUndefinedKeywordShapedNameIsRefusedInAnOrderBy() {
      assertUndefined("RETURN 1 AS a ORDER BY aISb", "aISb");
      assertUndefined("MATCH (n:P) RETURN n.id AS a ORDER BY aISb", "aISb");
    }

    @Test
    void aNameThatIsNotKeywordShapedStaysRefused() {
      assertUndefined("RETURN undefinedVar", "undefinedVar");
    }

    @Test
    void aDefinedKeywordShapedNameStillAnswers() {
      assertThat(rows("MATCH (fooANDbar:P) RETURN fooANDbar.id AS v")).containsExactly("{\"v\":1}");
      assertThat(rows("UNWIND [1] AS fooASbar RETURN fooASbar AS v")).containsExactly("{\"v\":1}");
      assertThat(rows("MATCH (n:P) WITH n.id AS fooINbar RETURN fooINbar AS v")).containsExactly("{\"v\":1}");
      assertThat(rows("MATCH (n:P) WITH n.id AS xANDy WHERE xANDy = 1 RETURN xANDy AS v")).containsExactly("{\"v\":1}");
      assertThat(rows("MATCH (n:P) WHERE n.id IN [1, 2] RETURN n.id AS v")).containsExactly("{\"v\":1}");
      assertThat(rows("MATCH (n:P) WHERE n.id = 1 AND n.id IS NOT NULL OR n.id = 2 RETURN n.id AS v")).containsExactly("{\"v\":1}");
      assertThat(rows("MATCH (n:P) RETURN n.id AS v ORDER BY v")).containsExactly("{\"v\":1}");
    }

    @Test
    void theExpressionsTheNameHeuristicWasMeantForStayValid() {
      // the spellings the skipped check was written for: lower-case names around a keyword, all of them defined
      final String with = "WITH true AS a, false AS b, 1 AS c, [1, 2] AS d, [true, false] AS eq, 2 AS x ";
      assertThat(rows(with + "RETURN [x IN eq WHERE x] AS r")).containsExactly("{\"r\":[true]}");
      assertThat(rows(with + "RETURN any(x IN eq WHERE x) AS r")).containsExactly("{\"r\":true}");
      assertThat(rows(with + "RETURN all(x IN eq WHERE x) AS r")).containsExactly("{\"r\":false}");
      assertThat(rows(with + "RETURN x IN d AS r")).containsExactly("{\"r\":true}");
      assertThat(rows(with + "RETURN c IN d AS r")).containsExactly("{\"r\":true}");
      assertThat(rows(with + "RETURN a AND b AS r")).containsExactly("{\"r\":false}");
      assertThat(rows(with + "RETURN a OR b AS r")).containsExactly("{\"r\":true}");
      assertThat(rows(with + "RETURN a XOR b AS r")).containsExactly("{\"r\":true}");
      assertThat(rows(with + "RETURN NOT b AS r")).containsExactly("{\"r\":true}");
      assertThat(rows(with + "RETURN a IS NOT NULL AND b IS NOT NULL AS r")).containsExactly("{\"r\":true}");
      assertThat(rows(with + "WHERE a AND NOT b AND c IN d RETURN c AS r")).containsExactly("{\"r\":1}");
      assertThat(rows(with + "RETURN reduce(s = c, x IN d | s + x) AS r")).containsExactly("{\"r\":4}");
    }

    private void assertUndefined(final String query, final String name) {
      assertThatThrownBy(() -> rows(query)).as(query).isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable").hasMessageContaining(name);
    }

    private List<String> rows(final String query) {
      final List<String> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet resultSet = database.command("opencypher", query)) {
          while (resultSet.hasNext()) {
            final Result row = resultSet.next();
            rows.add(row.toJSON().toString());
          }
        }
      });
      return rows;
    }
  }
}
