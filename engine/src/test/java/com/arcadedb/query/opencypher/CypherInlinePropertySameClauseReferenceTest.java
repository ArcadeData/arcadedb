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
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.MatchClause;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import com.arcadedb.query.opencypher.rewriter.SameClauseReferenceHoister;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An inline property value that reads a variable the same MATCH declares is a filter on the matched elements, as in Neo4j:
 * {@code MATCH (a {p: b.p})-[:R]->(b)} keeps the pairs whose properties agree. The value used to be resolved once per input row,
 * before the pattern bound any variable of its own, so {@code b.p} (and {@code n.q} in {@code (n {p: n.q})}, and {@code r.v} in
 * {@code -[r {w: r.v}]->}) was null and the pattern matched nothing, with no error. Every expected count below is the Neo4j 5.26 answer.
 */
class CypherInlinePropertySameClauseReferenceTest extends TestHelper {

  @BeforeEach
  void load() {
    database.command("opencypher", "CREATE (a:A {p: 1, q: 1}), (b:B {p: 1, q: 2}), (c:B {p: 2, q: 2}), "
        + "(a)-[:R {w: 1, v: 1}]->(b), (a)-[:R {w: 2, v: 3}]->(c), (b)-[:S]->(a)").close();
  }

  @Test
  void aNodeThatReadsItsOwnVariable() {
    assertThat(count("MATCH (n {p: n.q}) RETURN count(*) AS c")).as("a and c hold p = q").isEqualTo(2L);
    assertThat(count("MATCH (n {p: n.p, q: n.q}) RETURN count(*) AS c")).as("every node holds both").isEqualTo(3L);
    assertThat(count("MATCH (n:A {p: n.q}) RETURN count(*) AS c")).as("labelled").isEqualTo(1L);
  }

  @Test
  void aNodeThatReadsAVariableDeclaredLaterInThePattern() {
    assertThat(count("MATCH (a {p: b.p})-[:R]->(b) RETURN count(*) AS c")).isEqualTo(1L);
    assertThat(count("MATCH (a:A {p: b.p})-[:R]->(b) RETURN count(*) AS c")).as("labelled start").isEqualTo(1L);
    assertThat(count("MATCH (a {p: b.p})-[:R]->(b:B) RETURN count(*) AS c")).as("labelled end").isEqualTo(1L);
    assertThat(count("MATCH p = (a {p: b.p})-[:R]->(b) RETURN count(*) AS c")).as("named path").isEqualTo(1L);
  }

  @Test
  void aNodeThatReadsAVariableOfAnotherPatternOfTheClause() {
    assertThat(count("MATCH (b {p: a.p}), (a:A) RETURN count(*) AS c")).isEqualTo(2L);
    assertThat(count("MATCH (a:A), (b {p: a.p}) RETURN count(*) AS c")).as("written the other way round").isEqualTo(2L);
  }

  @Test
  void aRelationshipThatReadsItsOwnVariableOrANodeOfThePattern() {
    assertThat(count("MATCH (a:A)-[r:R {w: r.v}]->(b:B) RETURN count(*) AS c")).as("its own").isEqualTo(1L);
    assertThat(count("MATCH (a)-[r {w: r.w}]->(b) RETURN count(*) AS c")).as("its own, no type").isEqualTo(2L);
    assertThat(count("MATCH (a:A)-[r:R {w: b.q}]->(b:B) RETURN count(*) AS c")).as("a later node").isEqualTo(1L);
    assertThat(count("MATCH (a)-[r {w: b.q}]->(b:B) RETURN count(*) AS c")).as("a later node, no type").isEqualTo(1L);
  }

  @Test
  void anAnonymousElementCanReadAVariableOfThePattern() {
    assertThat(count("MATCH ({p: b.p})-[:R]->(b) RETURN count(*) AS c")).as("anonymous start").isEqualTo(1L);
    assertThat(count("MATCH (a)-[:R {w: b.q}]->(b) RETURN count(*) AS c")).as("anonymous relationship").isEqualTo(1L);
    try (final ResultSet rs = database.query("opencypher", "MATCH ({p: b.p})-[:R]->(b) RETURN *")) {
      assertThat(rs.hasNext()).isTrue();
      final Result row = rs.next();
      assertThat(row.getPropertyNames()).as("the generated variable stays out of RETURN *").isEqualTo(Set.of("b"));
      assertThat(rs.hasNext()).isFalse();
    }
  }

  @Test
  void optionalMatchKeepsItsRowWhenNothingAgrees() {
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (x:A) OPTIONAL MATCH (a {p: b.p})-[:R]->(b {q: 99}) RETURN count(*) AS c, count(a) AS ca")) {
      final Result row = rs.next();
      assertThat(((Number) row.getProperty("c")).longValue()).isEqualTo(1L);
      assertThat(((Number) row.getProperty("ca")).longValue()).isEqualTo(0L);
    }
    assertThat(count("MATCH (x:A) OPTIONAL MATCH (a {p: b.p})-[:R]->(b) RETURN count(a) AS c")).isEqualTo(1L);
  }

  @Test
  void aWriteReachesTheElementsTheMapSelects() {
    database.command("opencypher", "MATCH (n {q: n.q}) SET n.z = 1").close();
    assertThat(count("MATCH (n) WHERE n.z = 1 RETURN count(*) AS c")).as("all three hold q").isEqualTo(3L);
    database.command("opencypher", "MATCH (n {p: n.q}) DETACH DELETE n").close();
    assertThat(count("MATCH (n) RETURN count(*) AS c")).as("a and c hold p = q and are deleted, b is left").isEqualTo(1L);
  }

  @Test
  void entriesThatReadNothingOfTheClauseKeepTheirMeaning() {
    assertThat(count("MATCH (a:A) MATCH (b {p: a.p}) RETURN count(*) AS c")).as("an earlier clause's variable").isEqualTo(2L);
    assertThat(count("MATCH (a)-[r:R*1..2 {w: 1}]->(b) RETURN count(*) AS c")).as("a literal on a variable-length relationship")
        .isEqualTo(1L);
    assertThat(count("UNWIND [1, 2] AS x MATCH (n {p: x}) RETURN count(*) AS c")).as("a variable of UNWIND").isEqualTo(3L);
  }

  @Test
  void anonymousElementsOfTwoClausesAreNotJoined() {
    // first clause: the anonymous node is a (a.p = b.p over a-[:R]->b); second: it is b (b.p = a.q over b-[:S]->a)
    assertThat(count("MATCH ({p: x.p})-[:R]->(x) MATCH ({p: y.q})-->(y) RETURN count(*) AS c")).as("two anonymous nodes")
        .isEqualTo(1L);
    // first clause: only a-[:R {w: 2}]->c has w = c.q; second: a-[:R {w: 1}]->b and a-[:R {w: 2}]->c have w = the end's p
    assertThat(count("MATCH (a)-[{w: b.q}]->(b) MATCH (c)-[{w: d.p}]->(d) RETURN count(*) AS c")).as("two anonymous relationships")
        .isEqualTo(2L);
  }

  @Test
  void anonymousElementOfASubqueryBodyIsNotJoinedToTheOuterOne() {
    assertThat(count("MATCH ({p: x.p})-[:R]->(x) WHERE EXISTS { ({p: y.q})-->(y) } RETURN count(*) AS c")).as("bare pattern body")
        .isEqualTo(1L);
    assertThat(count("MATCH ({p: x.p})-[:R]->(x) WHERE EXISTS { MATCH ({p: y.q})-->(y) } RETURN count(*) AS c")).as("MATCH body")
        .isEqualTo(1L);
    assertThat(count("MATCH ({p: x.p})-[:R]->(x) RETURN COUNT { ({p: y.q})-->(y) } AS c")).as("COUNT body").isEqualTo(1L);
  }

  @Test
  void aNodeThatReadsAGroupVariableOfAQuantifiedPath() {
    // a-[:R]->b and a-[:R]->c are the only R paths, one repetition each: size(x) = 1 = a.p
    assertThat(count("MATCH (a) ((x)-[r:R]->(y)){1,2} (b) WHERE a.p = size(x) RETURN count(*) AS c")).as("the WHERE spelling")
        .isEqualTo(2L);
    assertThat(count("MATCH (a {p: size(x)}) ((x)-[r:R]->(y)){1,2} (b) RETURN count(*) AS c")).as("the inline spelling")
        .isEqualTo(2L);
  }

  @Test
  void anInlineEntryAndAnExplicitWhereBothApply() {
    assertThat(count("MATCH (n {p: n.q}) WHERE n:B RETURN count(*) AS c")).as("c only").isEqualTo(1L);
    assertThat(count("MATCH (n {p: n.q}) WHERE n.q = 1 RETURN count(*) AS c")).as("a only").isEqualTo(1L);
    assertThat(count("MATCH (n {p: n.q, q: 2}) RETURN count(*) AS c")).as("a kept literal entry and a moved one").isEqualTo(1L);
  }

  @Test
  void theRewrittenClause() {
    final MatchClause moved = firstMatch("MATCH (n {p: n.q}) RETURN n");
    final NodePattern node = moved.getPathPatterns().getFirst().getFirstNode();
    assertThat(node.hasExplicitProperties()).as("no entry is left, so no map is left either").isFalse();
    assertThat(node.getProperties()).isEmpty();
    assertThat(moved.hasWhereClause()).isTrue();
    assertThat(SameClauseReferenceHoister.hoist(moved)).as("nothing left to move").isSameAs(moved);

    final MatchClause kept = firstMatch("MATCH (n {p: n.q, q: 2}) RETURN n");
    assertThat(kept.getPathPatterns().getFirst().getFirstNode().getProperties()).containsOnlyKeys("q");

    final MatchClause literal = firstMatch("MATCH (n {p: 1}) RETURN n");
    assertThat(literal.hasWhereClause()).isFalse();
    assertThat(SameClauseReferenceHoister.hoist(literal)).isSameAs(literal);

    final String first = firstMatch("MATCH ({p: x.p})-->(x) RETURN x").getPathPatterns().getFirst().getFirstNode().getVariable();
    final String second = firstMatch("MATCH ({p: x.p})-->(x) RETURN x").getPathPatterns().getFirst().getFirstNode().getVariable();
    assertThat(InternalVariables.isInternal(first)).isTrue();
    assertThat(second).as("generated names never repeat").isNotEqualTo(first);
  }

  private static MatchClause firstMatch(final String cypher) {
    final CypherStatement statement = new Cypher25AntlrParser().parse(cypher);
    return statement.getMatchClauses().getFirst();
  }

  private long count(final String cypher) {
    try (final ResultSet rs = database.query("opencypher", cypher)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }
}
