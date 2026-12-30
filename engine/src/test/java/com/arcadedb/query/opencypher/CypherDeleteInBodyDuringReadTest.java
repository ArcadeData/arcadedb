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
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A MATCH is read to its end before a {@code CALL { }} after it deletes a node the MATCH may still have to read (#16290). Streamed, the
 * node a body deleted for one row was gone when the MATCH came to it: an index range of 250 nodes answered 150 rows, and a type of
 * 20,000 nodes lost 204. A body that deletes the node of its own row, or a node of another type, keeps the rows streaming.
 * <p>
 * The same holds for a FOREACH, a DELETE and a {@code CALL { }} of a node that an expression ahead of it found (#16295).
 */
class CypherDeleteInBodyDuringReadTest extends TestHelper {
  private static final int NODES = 250;

  @Override
  protected void beginTest() {
    for (final String type : new String[] { "A", "B", "Other" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
      database.command("sql", "CREATE INDEX ON " + type + " (id) NOTUNIQUE");
    }
    database.command("sql", "CREATE VERTEX TYPE SubA EXTENDS A");
    database.command("sql", "CREATE EDGE TYPE R");
    database.command("sql", "CREATE EDGE TYPE NEXT");
    database.command("sql", "CREATE PROPERTY A.x INTEGER");
    database.command("sql", "CREATE INDEX ON A (x) NOTUNIQUE");
    createNodes(NODES);
  }

  /** The row {@code i} of 250 deletes the node {@code i + 150}: 250 rows are answered, and 150 nodes are left. */
  @ParameterizedTest
  @ValueSource(strings = {
      "CALL (a) { MATCH (o:A {id: a.id + 150}) DETACH DELETE o }",
      "CALL (a) { MATCH (o:A {id: a.id + 150}) OPTIONAL MATCH (o)-[r]-() WITH o, collect(r) AS l FOREACH (q IN l | DELETE q) DELETE o }",
      "CALL { WITH a MATCH (o:A {id: a.id + 150}) DETACH DELETE o }",
      "CALL (a) { MATCH (o:A) WHERE o.id = a.id + 150 WITH o AS z DETACH DELETE z }",
      "CALL (a) { MATCH (o {id: a.id + 150}) DETACH DELETE o }",
      "CALL (a) { MATCH (o:A|B {id: a.id + 150}) DETACH DELETE o }",
      "CALL (a) { MATCH (o:A {id: a.id + 150}) WITH collect(o) AS l FOREACH (z IN l | DETACH DELETE z) }",
      "CALL (a) { MATCH (o:A {id: a.id + 150}) WITH collect(o) AS l UNWIND l AS z DETACH DELETE z }",
      "CALL (a) { MATCH (o:A {id: a.id + 150}) WITH collect(o) AS l DETACH DELETE l[0] }",
      "CALL (a) { FOREACH (z IN COLLECT { MATCH (o:A {id: a.id + 150}) RETURN o } | DETACH DELETE z) }",
      "CALL (a) { FOREACH (z IN [(a)-[:NEXT]->(o:A) | o] | DETACH DELETE z) }",
      "CALL (a) { MATCH (a)-[r:NEXT]->(:A) DETACH DELETE endNode(r) }",
      "CALL (a) { MATCH (:A)<-[r:NEXT]-(a) DETACH DELETE endNode(r) }",
      "CALL (a) { MATCH (a)-[r:NEXT]->(:A) WITH collect(r) AS l FOREACH (q IN l | DETACH DELETE endNode(q)) }",
      "CALL (a) { FOREACH (z IN [(a)-[e:NEXT]->(:A) | endNode(e)] | DETACH DELETE z) }",
      "CALL (a) { FOREACH (z IN [p = (a)-[:NEXT]->(:A) | nodes(p)[1]] | DETACH DELETE z) }",
      "CALL (a) { FOREACH (z IN [(a)-[:NEXT]->(o:A) | o][0..1] | DETACH DELETE z) }",
      "CALL (a) { FOREACH (z IN CASE WHEN a.y > 0 THEN [(a)-[:NEXT]->(o:A) | o] ELSE [] END | DETACH DELETE z) }",
      "CALL (a) { MATCH (a)-[:NEXT]->(o) WHERE o:A DETACH DELETE o }",
      "CALL (a) { MATCH p = (a)-[:NEXT]->(:A) FOREACH (r IN relationships(p) | DETACH DELETE endNode(r)) }",
      // a function that finds the node
      "CALL (a) { WITH apoc.cypher.runFirstColumnSingle('MATCH (o:A {id: $i}) RETURN o', {i: a.id + 150}) AS z DETACH DELETE z }",
      "CALL (a) { MATCH (o:$('A') {id: a.id + 150}) DETACH DELETE o }",
      // the name was another node's before
      "CALL (a) { OPTIONAL MATCH (o:B) WITH a, count(o) AS k MATCH (q:A {id: a.id + 150}) WITH collect(q) AS l UNWIND l AS o DETACH DELETE o }",
      "CALL (a) { MATCH (o:A {id: a.id + 150}) FOREACH (z IN [1] | DETACH DELETE o) }",
      "CALL (a) { MATCH (o:A {id: a.id + 150}) CALL (o) { DETACH DELETE o } }",
      "CALL (a) { MATCH (o:Other) DETACH DELETE o UNION MATCH (o:A {id: a.id + 150}) DETACH DELETE o }",
      "WITH a CALL (a) { MATCH (o:A {id: a.id + 150}) DETACH DELETE o }" })
  void everyRowIsReadBeforeABodyDeletes(final String body) {
    final String query = "MATCH (a:A) WHERE a.x > 0 " + body + " RETURN count(*) AS c";
    assertThat(barriers(query)).as(query).isEqualTo(1);
    database.begin();
    assertThat(count(query)).as(query).isEqualTo(NODES);
    assertThat(count("MATCH (a:A) RETURN count(a) AS c")).as(query).isEqualTo(150);
    database.rollback();
  }

  @ParameterizedTest
  @ValueSource(strings = { "MATCH (o:A {id: a.id + 150}) DETACH DELETE o", "MATCH (o:A {id: a.id + 150}) WITH o AS z DETACH DELETE z",
      "MATCH (o:A {id: a.id + 150}) WITH collect(o) AS l FOREACH (z IN l | DETACH DELETE z)",
      "FOREACH (z IN COLLECT { MATCH (o:A {id: a.id + 150}) RETURN o } | DETACH DELETE z)",
      "MATCH (a)-[r:NEXT]->(:A) DETACH DELETE endNode(r)",
      // the label is in another pattern
      "MATCH (a)-[:NEXT]->(o), (o:A) DETACH DELETE o", "MATCH (a)-[:NEXT]->(o) MATCH (o:A) DETACH DELETE o",
      // the label is a condition
      "MATCH (a)-[:NEXT]->(o) WHERE o:A DETACH DELETE o", "MATCH (a)-[:NEXT]->(o) WHERE o.x > 0 AND o:A|SubA DETACH DELETE o",
      "MATCH (a)-[:NEXT]->(o WHERE o:A) DETACH DELETE o", "MATCH (a)-[:NEXT]->(o) WITH o WHERE o:A DETACH DELETE o",
      "MATCH (a)-[r:NEXT]->(o WHERE o:A) DETACH DELETE endNode(r)", "MATCH (a)-[:NEXT]->(o) MATCH (o WHERE o:A) DETACH DELETE o",
      "FOREACH (z IN [(a)-[:NEXT]->(o) WHERE o:A | o] | DETACH DELETE z)",
      // the label is on what a list hands on
      "MATCH (a)-[:NEXT]->(o) WITH collect(o) AS l UNWIND l AS z MATCH (z:A) DETACH DELETE z",
      "UNWIND [(a)-[:NEXT]->(o) | o] AS z MATCH (z:A) DETACH DELETE z",
      "UNWIND COLLECT { MATCH (a)-[:NEXT]->(o) RETURN o } AS z MATCH (z:A) DETACH DELETE z",
      "UNWIND CASE WHEN a.y > 0 THEN [(a)-[:NEXT]->(o) | o] ELSE [] END AS z MATCH (z:A) DETACH DELETE z",
      "MATCH (a)-[r:NEXT]->() WITH endNode(r) AS z MATCH (z:A) DETACH DELETE z",
      "MATCH p = (a)-[:NEXT]->() WITH nodes(p)[1] AS z WHERE z:A DETACH DELETE z",
      "WITH 1 AS k MATCH (o:A {id: a.id + 150}) DETACH DELETE o",
      // no label, and no way from the row to the node
      "MATCH (o {id: a.id + 150}) DETACH DELETE o" })
  void inBatches(final String body) {
    final String query = "MATCH (a:A) WHERE a.x > 0 CALL (a) { " + body + " } IN TRANSACTIONS OF 10 ROWS";
    assertThat(barriers(query)).isEqualTo(1);
    database.command("opencypher", query).close();
    assertThat(count("MATCH (a:A) RETURN count(a) AS c")).isEqualTo(150);
  }

  /** A scan of the type loses rows as an index range does, once the type holds more pages than the scan reads ahead. */
  @Test
  void aScanOfALargeType() {
    createNodes(20_000);
    database.begin();
    assertThat(count("MATCH (a:A) CALL (a) { MATCH (o:A {id: a.id + 150}) DETACH DELETE o } RETURN count(*) AS c")).isEqualTo(20_000);
    assertThat(count("MATCH (a:A) RETURN count(a) AS c")).isEqualTo(150);
    database.rollback();
  }

  /** The node is found by an expression, in the clause that deletes it or ahead of it (#16295): the row i deletes the node i + 150. */
  @ParameterizedTest
  @ValueSource(strings = {
      "FOREACH (z IN [(a)-[:NEXT]->(o:A) | o] | DETACH DELETE z)",
      "FOREACH (z IN [(a)-[:NEXT]->(o) | o] | DETACH DELETE z)",
      "FOREACH (r IN [(a)-[r:NEXT]->(:A) | r] | DETACH DELETE endNode(r))",
      "FOREACH (i IN [1] | FOREACH (z IN COLLECT { MATCH (a)-[:NEXT]->(o:A) RETURN o } | DETACH DELETE z))",
      "FOREACH (z IN [p = (a)-[:NEXT]->(:A) | nodes(p)[1]] | DETACH DELETE z)",
      "FOREACH (r IN [(a)-[r:NEXT]->(:A) | r] | DETACH DELETE rel.endNode(r))",
      "FOREACH (z IN [p = (a)-[:NEXT]->(:A) | path.elements(p)[2]] | DETACH DELETE z)",
      "FOREACH (z IN [a] | DETACH DELETE head([(z)-[:NEXT]->(o:A) | o]))",
      "WITH a, [(a)-[:NEXT]->(o:A) | o] AS l FOREACH (z IN l | DETACH DELETE z)",
      "WITH a, [(a)-[:NEXT]->(o:A) | {n: o}] AS l FOREACH (z IN [x IN l | x.n] | DETACH DELETE z)",
      "WITH a, head(COLLECT { MATCH (o:A {id: a.id + 150}) RETURN o }) AS o DETACH DELETE o",
      "WITH a, head(COLLECT { MATCH (o:A {id: a.id + 150}) RETURN o }) AS o WITH a, o AS z DETACH DELETE z",
      "WITH a, CASE WHEN a.id > 0 THEN head([(a)-[:NEXT]->(o:A) | o]) END AS o DETACH DELETE o",
      "WITH a UNWIND COLLECT { OPTIONAL MATCH (o:A {id: a.id + 150}) RETURN o } AS o DETACH DELETE o",
      "WITH a, apoc.cypher.runFirstColumnSingle('MATCH (o:A {id: $i}) RETURN o', {i: a.id + 150}) AS o DETACH DELETE o",
      "DETACH DELETE head([(a)-[:NEXT]->(o:A) | o])",
      "WITH a, head(COLLECT { MATCH (o:A {id: a.id + 150}) RETURN o }) AS o CALL (o) { DETACH DELETE o }",
      "WITH a, head(COLLECT { MATCH (o:A {id: a.id + 150}) RETURN o }) AS o CALL { WITH o DETACH DELETE o }",
      "WITH a, [(a)-[:NEXT]->(o:A) | o] AS l CALL (l) { FOREACH (z IN l | DETACH DELETE z) }",
      "WITH a, [(a)-[:NEXT]->(o:A) | o] AS l CALL (*) { UNWIND l AS z DETACH DELETE z }" })
  void everyRowIsReadBeforeANodeAnExpressionFoundIsDeleted(final String clauses) {
    for (final String property : new String[] { "x", "y" }) {
      final String query = "MATCH (a:A) WHERE a." + property + " > 0 " + clauses + " RETURN count(*) AS c";
      database.begin();
      assertThat(count(query)).as(query).isEqualTo(NODES);
      assertThat(count("MATCH (a:A) RETURN count(a) AS c")).as(query).isEqualTo(150);
      database.rollback();
    }
  }

  @Test
  void aBarrierHoldsTheRowsAheadOfAnExpression() {
    assertThat(barriers("MATCH (a:A) FOREACH (z IN [(a)-[:NEXT]->(o:A) | o] | DETACH DELETE z)")).isEqualTo(1);
    assertThat(barriers("MATCH (a:A) WITH a, [(a)-[:NEXT]->(o:A) | o] AS l CALL (l) { FOREACH (z IN l | DETACH DELETE z) }")).isEqualTo(1);
    assertThat(barriers("MATCH (a:A) WITH a, [(a)-[:NEXT]->(o:SubA) | o] AS l CALL (l) { FOREACH (z IN l | DETACH DELETE z) } IN TRANSACTIONS"))
        .isEqualTo(1);
    // the label is written after the expression: in the body, or in a MATCH ahead of it
    assertThat(barriers("MATCH (a:A) WITH a, [(a)-[:NEXT]->(o) | o] AS l "
        + "CALL (l) { UNWIND l AS z MATCH (z:A) DETACH DELETE z } IN TRANSACTIONS")).isEqualTo(1);
    assertThat(barriers("MATCH (a:A) WITH a, head([(a)-[:NEXT]->(o) | o]) AS o MATCH (o:A) WITH o ORDER BY o.id "
        + "CALL (o) { DETACH DELETE o } IN TRANSACTIONS")).isEqualTo(1);
  }

  @Test
  void aScanOfALargeTypeAheadOfAnExpression() {
    createNodes(20_000);
    for (final String clauses : new String[] { "FOREACH (z IN [(a)-[:NEXT]->(o:A) | o] | DETACH DELETE z)",
        "WITH a, head([(a)-[:NEXT]->(o:A) | o]) AS o DETACH DELETE o", "DETACH DELETE head([(a)-[:NEXT]->(o:A) | o])",
        "DETACH DELETE head([(a)-[:NEXT]->(o:A) | o]) WITH a CREATE (:Other)",
        "WITH a, [(a)-[:NEXT]->(o:A) | o] AS l CALL (l) { FOREACH (z IN l | DETACH DELETE z) }" }) {
      final String query = "MATCH (a:A) " + clauses + " RETURN count(*) AS c";
      database.begin();
      assertThat(count(query)).as(query).isEqualTo(20_000);
      database.rollback();
    }
  }

  /** The WITH reads the list of every row before the first DELETE, also when the node deleted is one no MATCH reads. */
  @Test
  void anExpressionIsReadForEveryRowBeforeTheDelete() {
    database.command("opencypher", "MATCH (a:A) WITH collect(a) AS l CREATE (b:B {id: 1}) FOREACH (a IN l | CREATE (a)-[:R]->(b))").close();
    for (final String clause : new String[] { "FOREACH (z IN l | DETACH DELETE z)", "CALL (l) { FOREACH (z IN l | DETACH DELETE z) }" }) {
      database.begin();
      assertThat(count("MATCH (a:A) WITH a, [(a)-[:R]->(o:B) | o] AS l, size([(a)-[:R]->(o:B) | 1]) AS k " + clause
          + " RETURN sum(k) AS c")).as(clause).isEqualTo(NODES);
      database.rollback();
    }
  }

  /** What an expression found holds no row back when it is the row's own node, one of another type, or a relationship. */
  @ParameterizedTest
  @ValueSource(strings = { "FOREACH (z IN [a] | DETACH DELETE z)", "FOREACH (z IN [(a)-[:R]->(o:B) | o] | DETACH DELETE z)",
      "FOREACH (z IN [(a)-[r:NEXT]->(:A) | r] | DELETE z)", "FOREACH (z IN COLLECT { MATCH (a)-[r:NEXT]->(:A) RETURN r } | DELETE z)",
      "FOREACH (z IN CASE WHEN size([(a)-[:NEXT]->(o:A) | o]) > 0 THEN [a] ELSE [] END | DETACH DELETE z)",
      "FOREACH (z IN [x IN [a] WHERE EXISTS { (x)-[:NEXT]->(:A) }] | DETACH DELETE z)",
      "WITH a, [(a)-[r:NEXT]->(:A) | r] AS l FOREACH (r IN l | DELETE r)", "WITH a AS z FOREACH (i IN [z] | DETACH DELETE i)",
      "WITH a, [(a)-[r:NEXT]->(:A) | r] AS l FOREACH (r IN l | DETACH DELETE startNode(r))",
      "FOREACH (z IN [x IN [(a)-[:R]->(o) | o] WHERE x:B] | DETACH DELETE z)",
      "WITH a, size([(a)-[:NEXT]->(o:A) | o]) AS k CALL (a) { DETACH DELETE a } IN TRANSACTIONS",
      "WITH a, [(a)-[:R]->(o:B) | o] AS l CALL (a, l) { FOREACH (z IN l | DETACH DELETE z) DETACH DELETE a } IN TRANSACTIONS",
      "WITH a, [(a)-[:R]->(o) | o] AS l CALL (a, l) { FOREACH (z IN l | DETACH DELETE z) DETACH DELETE a } IN TRANSACTIONS",
      "WITH collect(a) AS l UNWIND l AS a WITH a FOREACH (z IN [(a)-[:NEXT]->(o:A) | o] | DETACH DELETE z)" })
  void aPurgeOfWhatAnExpressionFoundStreams(final String clauses) {
    assertThat(barriers("MATCH (a:A) WHERE a.x > 0 " + clauses)).as(clauses).isZero();
  }

  /** A type above or below the one the MATCH reads holds its nodes too, and so does one a node may have besides it. */
  @Test
  void aTypeThatSharesNodesWithTheOneRead() {
    assertThat(barriers("MATCH (a:A) CALL (a) { MATCH (o:SubA {id: a.id + 1}) DETACH DELETE o }")).isEqualTo(1);
    assertThat(barriers("MATCH (a:SubA) CALL (a) { MATCH (o:A {id: a.id + 1}) DETACH DELETE o }")).isEqualTo(1);
    assertThat(barriers("MATCH (a) CALL (a) { MATCH (o:B {id: a.id + 1}) DETACH DELETE o }")).isEqualTo(1);
    assertThat(barriers("MATCH (a:A) CALL (a) { MATCH (o:B {id: a.id + 1}) DETACH DELETE o }")).isZero();
    database.command("opencypher", "CREATE (:A:B {id: -1})").close();
    assertThat(barriers("MATCH (a:A) CALL (a) { MATCH (o:B {id: a.id + 1}) DETACH DELETE o }")).isEqualTo(1);
  }

  /** A purge holds no row back: the node of the row itself, one of another type, a relationship, a node the body creates. */
  @ParameterizedTest
  @ValueSource(strings = { "CALL (a) { DETACH DELETE a }", "CALL { WITH a DETACH DELETE a }", "CALL (*) { DETACH DELETE a }",
      "CALL (a) { DETACH DELETE a } IN TRANSACTIONS", "CALL (a) { WITH a WHERE a.y > 1 DETACH DELETE a } IN TRANSACTIONS",
      "CALL (a) { FOREACH (z IN [a] | DETACH DELETE z) } IN TRANSACTIONS",
      "CALL (a) { FOREACH (z IN CASE WHEN a.y > 1 THEN [1] ELSE [] END | DETACH DELETE a) } IN TRANSACTIONS",
      "CALL (a) { MATCH (a)-[:R]->(o:B) DETACH DELETE o } IN TRANSACTIONS", "CALL (a) { MATCH (a)-[r:R]->() DELETE r } IN TRANSACTIONS",
      "CALL (a) { CREATE (n:B) DELETE n }", "CALL (a) { WITH a AS z DETACH DELETE z }", "CALL (a) { UNWIND [a] AS z DETACH DELETE z }",
      "CALL (a) { MATCH (a)-[:R]->(o:B) WITH o AS z DETACH DELETE z }",
      "CALL (a) { MATCH (a)-[r:R]->() WITH collect(r) AS l FOREACH (q IN l | DELETE q) }",
      "CALL (a) { MATCH (a)-[r:R]->(:B) DETACH DELETE endNode(r) }", "CALL (a) { MATCH p = (a)-[:R]->(:B) DETACH DELETE p }",
      "CALL (*) { MATCH (a:A)-[:R]->(o:B) DETACH DELETE o, a } IN TRANSACTIONS",
      "CALL (a) { MATCH (a)-[:NEXT]->(x:A) MATCH (x)-[:R]->(o) DETACH DELETE o } IN TRANSACTIONS",
      "CALL (a) { MATCH p = (a)-[:NEXT]->(:A) FOREACH (r IN relationships(p) | DELETE r) } IN TRANSACTIONS",
      "CALL (a) { FOREACH (z IN CASE WHEN EXISTS { (a)-[:NEXT]->(:A) } THEN [a] ELSE [] END | DETACH DELETE z) } IN TRANSACTIONS",
      "CALL (a) { MATCH (a)-[:R]->(o) MATCH (o:B) DETACH DELETE o }", "CALL (a) { CREATE p = (:B) DETACH DELETE p }",
      "CALL { WITH * MATCH (a:A)-[:R]->(o:B) DETACH DELETE o, a } IN TRANSACTIONS",
      // what is deleted is the relationships, or the nodes of another type, found beside a node of the type read
      "CALL (a) { FOREACH (r IN [(a)-[e:NEXT]->(:A) | e] | DELETE r) }",
      "CALL (a) { FOREACH (r IN COLLECT { MATCH (a)-[e:NEXT]->(:A) RETURN e } | DELETE r) }",
      "CALL (a) { FOREACH (r IN [p = (a)-[:NEXT]->(:A) | relationships(p)[0]] | DELETE r) }",
      "CALL (a) { UNWIND [(a)-[:NEXT]->(:A)-[:R]->(o:B) | o] AS z DETACH DELETE z }",
      "CALL (a) { MATCH (a)-[:R]->(o:B) WITH collect(o) AS l FOREACH (z IN apoc.coll.toSet(l) | DETACH DELETE z) }",
      // the end of the relationship is the row's own node
      "CALL (a) { MATCH (a)-[r:NEXT]->(:A) DETACH DELETE startNode(r) } IN TRANSACTIONS",
      "CALL (a) { MATCH (a)<-[r:NEXT]-(:A) DETACH DELETE endNode(r) }", "CALL (a) { MATCH (:A)-[r:NEXT]->(a) DETACH DELETE endNode(r) }",
      "CALL (a) { MATCH (a)-[r:NEXT]->(:A) WITH startNode(r) AS z WHERE z:A DETACH DELETE z } IN TRANSACTIONS",
      "CALL (a) { MATCH (a)-[r:NEXT]->() WITH startNode(r) AS z WHERE z:A DETACH DELETE z } IN TRANSACTIONS",
      // a name the subquery lists is still the row's own after a WITH that does not list it
      "CALL (a) { WITH 1 AS k MATCH (a:A) DETACH DELETE a } IN TRANSACTIONS", "CALL (*) { WITH 1 AS k MATCH (a:A) DETACH DELETE a }",
      "CALL (a) { FOREACH (r IN CASE WHEN a.y > 1 THEN [(a)-[e:NEXT]->(:A) | e] ELSE [] END | DELETE r) }",
      // the label of another type is a condition, or on what a list hands on
      "CALL (a) { MATCH (a)-[:R]->(o) WHERE o:B DETACH DELETE o }",
      "CALL (a) { MATCH (a)-[:R]->(o) WITH [o] AS l UNWIND l AS z MATCH (z:B) DETACH DELETE z }",
      // the body names no label: a purge in batches is not made to hold every row for a node that may be of any type
      "CALL (a) { MATCH (a)-[:R]->(o) DETACH DELETE o, a } IN TRANSACTIONS" })
  void aPurgeStreams(final String body) {
    assertThat(barriers("MATCH (a:A) WHERE a.x > 0 " + body)).as(body).isZero();
  }

  /** A relationship matched without a direction, or one of a chain, can start at the other node as well. */
  @ParameterizedTest
  @ValueSource(strings = { "MATCH (a)-[r:NEXT]-(:A) DETACH DELETE startNode(r)", "MATCH (a)-[r:NEXT*1..2]->(:A) DETACH DELETE startNode(r[0])",
      "MATCH (a)-[r:NEXT]->(:A) MATCH (a)<-[q:NEXT]-(:A) UNWIND [r, q] AS e DETACH DELETE startNode(e)" })
  void anEndThatCanBeEitherNodeIsReadFirst(final String body) {
    assertThat(barriers("MATCH (a:A) CALL (a) { " + body + " }")).as(body).isEqualTo(1);
  }

  /** A predicate on the row's own node reads that node, not any node. */
  @ParameterizedTest
  @ValueSource(strings = { "WHERE NOT (a)-[:NEXT]->(:Other)", "WHERE EXISTS { (a)-[:NEXT]->(:A) }", "WHERE NOT (a)-[:NEXT]->()",
      "WHERE NOT EXISTS { MATCH (a)-[:NEXT]->(m), (m)-[:NEXT]->(k) }", "WHERE NOT EXISTS { MATCH (a)-[:NEXT]->(m) MATCH (m)-[:NEXT]->(k) }",
      "WITH a, COUNT { (a)-[:NEXT]->(:A) } AS k", "WITH a, size([(a)-[:NEXT]->(m:A) | 1]) AS k" })
  void aPurgeBehindAPredicateOnTheRowStreams(final String predicate) {
    final String query = "MATCH (a:A) " + predicate + " CALL (a) { MATCH (a)-[:R]->(o:B) DETACH DELETE o } IN TRANSACTIONS";
    assertThat(barriers(query)).as(query).isZero();
  }

  /** A predicate that walks through nodes of any label, or of the label deleted, has to be read for every row first. */
  @ParameterizedTest
  @ValueSource(strings = { "WHERE (a)-[:NEXT|R*2..2]->(:Other)", "WHERE NOT (a)-[:R]->(:B)", "WHERE NOT (a)-[:R]->()" })
  void aPredicateThatCanReadWhatTheBodyDeletes(final String predicate) {
    assertThat(barriers("MATCH (a:A) " + predicate + " CALL (a) { MATCH (o:B {id: a.id + 1}) DETACH DELETE o }")).as(predicate).isEqualTo(1);
  }

  /** A name that a comprehension binds is another node in the next one, which reads any node. */
  @Test
  void aNameOfOneComprehensionIsAnotherNodeInTheNext() {
    final String body = " CALL (a) { MATCH (o:Other {id: a.id}) DETACH DELETE o } IN TRANSACTIONS";
    assertThat(barriers("MATCH (a:A) WITH a, [(n:B)-[:R]->() | n.id] AS k, [(n)-[:R]->() | n.id] AS l" + body)).isEqualTo(1);
    assertThat(barriers("MATCH (a:A) WITH a, [(n:B)-[:R]->() | n.id] AS k, [(n:B)-[:R]->() | n.id] AS l" + body)).isZero();
  }

  /** The label a node has in one pattern of a MATCH holds in the others. */
  @Test
  void aNodeOfSeveralPatterns() {
    assertThat(barriers("MATCH (a:A), (a)-[:R]->(n:B) CALL (a) { MATCH (o:Other {id: a.id}) DELETE o }")).isZero();
    assertThat(barriers("MATCH (a)-[:R]->(n:B), (a:A) CALL (a) { MATCH (o:Other {id: a.id}) DELETE o }")).isZero();
  }

  /** Rows no MATCH reads are held back by none. */
  @Test
  void rowsOfNoMatchStream() {
    assertThat(barriers("UNWIND range(1, 10) AS i CALL (i) { MATCH (o:A {id: i}) DETACH DELETE o } IN TRANSACTIONS")).isZero();
    assertThat(barriers("MATCH (a:A) WITH collect(a.id) AS l UNWIND l AS i CALL (i) { MATCH (o:A {id: i}) DETACH DELETE o }")).isZero();
  }

  private void createNodes(final int nodes) {
    database.transaction(() -> {
      database.command("sql", "DELETE FROM A").close();
      final MutableVertex[] created = new MutableVertex[nodes + 1];
      for (int i = 1; i <= nodes; i++) {
        created[i] = database.newVertex("A");
        created[i].set("id", i).set("x", i).set("y", i).save();
      }
      for (int i = 1; i + 150 <= nodes; i++)
        created[i].newEdge("NEXT", created[i + 150]);
    });
  }

  private int barriers(final String query) {
    try (final ResultSet rows = database.command("opencypher", "EXPLAIN " + query)) {
      return rows.getExecutionPlan().orElseThrow().prettyPrint(0, 2).split("\\+ EAGER", -1).length - 1;
    }
  }

  private int count(final String query) {
    try (final ResultSet rows = database.command("opencypher", query, Map.of())) {
      return rows.next().<Number>getProperty("c").intValue();
    }
  }
}
