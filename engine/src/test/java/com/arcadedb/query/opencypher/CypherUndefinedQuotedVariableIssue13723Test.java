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
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/13723: a backtick-quoted name that is not a variable in scope
 * is refused like an unquoted one ({@code Variable `no such` not defined} in Neo4j) whatever characters it holds. The scope check
 * used to skip every name {@code CypherSemanticValidator.isValidVariableName} refuses (letters, digits and "_" only: a guard for
 * names the parser made out of raw expression text), which is what a quoted name with a space, a dash or a brace is, so such a
 * reference read null.
 */
class CypherUndefinedQuotedVariableIssue13723Test extends TestHelper {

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
