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
import com.arcadedb.database.Database;
import com.arcadedb.database.Record;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.query.opencypher.executor.operators.RowBuffer;
import com.arcadedb.query.opencypher.paths.BothPaths;
import com.arcadedb.query.opencypher.paths.Outcome;
import com.arcadedb.query.opencypher.paths.Verdict;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A {@code MATCH} that receives input rows in a statement that writes, such as
 * {@code UNWIND $rows AS r MATCH (n:T {id: r.id}) SET n.x = r.x} (#15799): the rows it returns and the graph it leaves, pinned as
 * literals before that shape moves from the legacy steps to the optimizer. Each expected row is the values of the row joined by a
 * dash, in the order of the RETURN columns. The graph is pinned as what the statement changed: a line with a minus for each node or
 * relationship that is no longer as it was, a line with a plus for each one as it is now.
 * <p>
 * The fixture, in which the nodes of each type have the ids 1, 2 and 3 and are named after them:
 * <pre>
 * T (id unique index):      t1 v 10, t2 v 20, t3 v 30, 't' without id
 * U (no index):             u1, u2, u3, 'u' without id
 * C (index on k1, k2):      c11, c12, c21, named after their two keys
 * Q (id unique index):      q1, and q7 with the id 7
 * A (id unique index):      a1, a2, a3
 * R:                        a1-&gt;a2 (n 1), a1-&gt;a3 (n 2), a2-&gt;a3 (n 3)
 * N, S:                     a type of nodes and one of relationships, both empty
 * </pre>
 */
class CypherMatchInputRowsWriteTest extends TestHelper {

  @Override
  protected void beginTest() {
    // a CREATE collects 20,000 rows before it writes: with a batch of ten it writes while the MATCH before it is read
    GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.setValue(10);
    fixture(database);
  }

  @Override
  protected void endTest() {
    GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.reset();
  }

  // What the MATCH reads

  @Test
  void anIndexedKey() {
    assertPin("""
        UNWIND [{id: 1, x: 7}, {id: 3, x: 8}] AS r
        MATCH (n:T {id: r.id}) SET n.x = r.x RETURN n.name, n.x""", rows("t1-7", "t3-8"),
        "-T{id=1, name=t1, v=10}", "+T{id=1, name=t1, v=10, x=7}",
        "-T{id=3, name=t3, v=30}", "+T{id=3, name=t3, v=30, x=8}");
  }

  @Test
  void aKeyWithoutIndex() {
    assertPin("""
        UNWIND [{id: 1, x: 7}, {id: 3, x: 8}] AS r
        MATCH (n:U {id: r.id}) SET n.x = r.x RETURN n.name, n.x""", rows("u1-7", "u3-8"),
        "-U{id=1, name=u1}", "+U{id=1, name=u1, x=7}",
        "-U{id=3, name=u3}", "+U{id=3, name=u3, x=8}");
  }

  /** Each node is written once per input row, the later rows over what the earlier ones wrote. */
  @Test
  void noKey() {
    assertPin("""
        UNWIND [1, 2] AS k
        MATCH (n:Q) SET n.x = coalesce(n.x, 0) + k RETURN k, n.name""", rows("1-q1", "1-q7", "2-q1", "2-q7"),
        "-Q{id=1, name=q1}", "+Q{id=1, name=q1, x=3}",
        "-Q{id=7, name=q7}", "+Q{id=7, name=q7, x=3}");
  }

  @Test
  void aCompositeKey() {
    assertPin("""
        UNWIND [{a: 1, b: 2}, {a: 2, b: 2}, {a: 2, b: 1}] AS r
        MATCH (n:C {k1: r.a, k2: r.b}) SET n.x = r.b RETURN n.name""", rows("c12", "c21"),
        "-C{k1=1, k2=2, name=c12}", "+C{k1=1, k2=2, name=c12, x=2}",
        "-C{k1=2, k2=1, name=c21}", "+C{k1=2, k2=1, name=c21, x=1}");
  }

  @Test
  void aPrefixOfACompositeKey() {
    assertPin("""
        UNWIND [1, 3] AS k
        MATCH (n:C {k1: k}) SET n.x = k RETURN n.name""", rows("c11", "c12"),
        "-C{k1=1, k2=1, name=c11}", "+C{k1=1, k2=1, name=c11, x=1}",
        "-C{k1=1, k2=2, name=c12}", "+C{k1=1, k2=2, name=c12, x=1}");
  }

  @Test
  void anInList() {
    assertPin("""
        UNWIND [{ids: [1, 2, 9], x: 1}, {ids: [], x: 5}, {ids: [2], x: 2}] AS r
        MATCH (n:T) WHERE n.id IN r.ids SET n.x = coalesce(n.x, 0) + r.x RETURN r.x, n.name""", rows("1-t1", "1-t2", "2-t2"),
        "-T{id=1, name=t1, v=10}", "+T{id=1, name=t1, v=10, x=1}",
        "-T{id=2, name=t2, v=20}", "+T{id=2, name=t2, v=20, x=3}");
  }

  @Test
  void aLabelDisjunction() {
    assertPin("""
        UNWIND [1, 7] AS k
        MATCH (n:T|Q {id: k}) SET n.x = k RETURN n.name""", rows("t1", "q1", "q7"),
        "-T{id=1, name=t1, v=10}", "+T{id=1, name=t1, v=10, x=1}",
        "-Q{id=1, name=q1}", "+Q{id=1, name=q1, x=1}",
        "-Q{id=7, name=q7}", "+Q{id=7, name=q7, x=7}");
  }

  @Test
  void aNodeWithoutLabel() {
    assertPin("""
        UNWIND [3, 7] AS k
        MATCH (n {id: k}) SET n.x = k RETURN n.name""", rows("t3", "u3", "a3", "q7"),
        "-T{id=3, name=t3, v=30}", "+T{id=3, name=t3, v=30, x=3}",
        "-U{id=3, name=u3}", "+U{id=3, name=u3, x=3}",
        "-A{id=3, name=a3}", "+A{id=3, name=a3, x=3}",
        "-Q{id=7, name=q7}", "+Q{id=7, name=q7, x=7}");
  }

  @Test
  void aRecordIdFromTheRow() {
    assertPin("""
        MATCH (t:T) WHERE t.id IN [1, 3] WITH collect(id(t)) AS ids UNWIND ids AS i
        MATCH (n) WHERE id(n) = i SET n.x = 1 RETURN n.name""", rows("t1", "t3"),
        "-T{id=1, name=t1, v=10}", "+T{id=1, name=t1, v=10, x=1}",
        "-T{id=3, name=t3, v=30}", "+T{id=3, name=t3, v=30, x=1}");
  }

  @Test
  void aBoundNodeExpanded() {
    assertPin("""
        MATCH (a:A) WITH a
        MATCH (a)-[r:R]->(b) SET b.x = coalesce(b.x, 0) + r.n RETURN a.name, b.name""", rows("a1-a2", "a1-a3", "a2-a3"),
        "-A{id=2, name=a2}", "+A{id=2, name=a2, x=1}",
        "-A{id=3, name=a3}", "+A{id=3, name=a3, x=5}");
  }

  @Test
  void twoFreeParts() {
    assertPin("""
        UNWIND [{a: 1, b: 2}, {a: 3, b: 9}, {a: 2, b: 2}] AS r
        MATCH (a:T {id: r.a}), (b:T {id: r.b}) CREATE (a)-[s:S {n: r.a}]->(b) RETURN a.name, s.n, b.name""",
        rows("t1-1-t2", "t2-2-t2"),
        "+t1-S{n=1}->t2", "+t2-S{n=2}->t2");
  }

  /** The values of the file are texts, converted to the declared type of the key. */
  @Test
  void loadCsv() throws IOException {
    final Path directory = Path.of("./target/test-data/" + getClass().getSimpleName());
    Files.createDirectories(directory);
    final Path file = directory.resolve("rows.csv");
    Files.writeString(file, "id,x\n1,7\n3,8\n9,9\n");
    assertPin("LOAD CSV WITH HEADERS FROM '" + file.toAbsolutePath().toUri() + "' AS row\n"
            + "MATCH (n:T {id: row.id}) SET n.x = toInteger(row.x) RETURN n.name", rows("t1", "t3"),
        "-T{id=1, name=t1, v=10}", "+T{id=1, name=t1, v=10, x=7}",
        "-T{id=3, name=t3, v=30}", "+T{id=3, name=t3, v=30, x=8}");
  }

  // What the statement writes

  /** The node of the row is the one the statement wrote, not a copy read before. */
  @Test
  void aSetThatReturnsTheNode() {
    assertPin("""
        UNWIND [1, 3, 1] AS k
        MATCH (n:T {id: k}) SET n.x = k RETURN n""",
        rows("T{id=1, name=t1, v=10, x=1}", "T{id=3, name=t3, v=30, x=3}", "T{id=1, name=t1, v=10, x=1}"),
        "-T{id=1, name=t1, v=10}", "+T{id=1, name=t1, v=10, x=1}",
        "-T{id=3, name=t3, v=30}", "+T{id=3, name=t3, v=30, x=3}");
  }

  @Test
  void aSetOfAMap() {
    assertPin("""
        UNWIND [{id: 1, v: null, w: 'a'}, {id: 2, w: 'b'}] AS r
        MATCH (n:T {id: r.id}) SET n += r RETURN n.name, n.w""", rows("t1-a", "t2-b"),
        "-T{id=1, name=t1, v=10}", "+T{id=1, name=t1, w=a}",
        "-T{id=2, name=t2, v=20}", "+T{id=2, name=t2, v=20, w=b}");
  }

  @Test
  void aRemoveOfAProperty() {
    assertPin("""
        UNWIND [1, 2] AS k
        MATCH (n:T {id: k}) REMOVE n.v RETURN n.name, n.v""", rows("t1-null", "t2-null"),
        "-T{id=1, name=t1, v=10}", "+T{id=1, name=t1}",
        "-T{id=2, name=t2, v=20}", "+T{id=2, name=t2}");
  }

  /** The new label moves the node to another type while the later rows still look nodes up by the old one. */
  @Test
  void aSetOfALabel() {
    assertPin("""
        UNWIND [1, 2, 1] AS k
        MATCH (n:T {id: k}) SET n:L RETURN k, labels(n)""", rows("1-[L, T]", "2-[L, T]", "1-[L, T]"),
        "-T{id=1, name=t1, v=10}", "+L:T{id=1, name=t1, v=10}",
        "-T{id=2, name=t2, v=20}", "+L:T{id=2, name=t2, v=20}");
  }

  @Test
  void aSetOfALabelOnANodeWithRelationships() {
    assertPin("""
        MATCH (a:A) WITH a
        MATCH (a)-[:R]->(b) SET b:L RETURN a.name, b.name""", rows("a1-a2", "a1-a3", "a2-a3"),
        "-A{id=2, name=a2}", "+A:L{id=2, name=a2}",
        "-A{id=3, name=a3}", "+A:L{id=3, name=a3}");
  }

  @Test
  void aCreateOfANode() {
    assertPin("""
        UNWIND [1, 2, 9] AS k
        MATCH (n:T {id: k}) CREATE (c:N {id: n.v}) RETURN n.name, c.id""", rows("t1-10", "t2-20"),
        "+N{id=10}", "+N{id=20}");
  }

  @Test
  void aCreateOfARelationshipToANewNode() {
    assertPin("""
        UNWIND [1, 1] AS k
        MATCH (n:U {id: k}) CREATE (n)-[:S {n: k}]->(:N {name: 'new'})""", rows(),
        "+N{name=new}", "+N{name=new}", "+u1-S{n=1}->new", "+u1-S{n=1}->new");
  }

  /** The second pair has no relationship until its first row creates one, which its second row finds. */
  @Test
  void aMergeOfARelationship() {
    assertPin("""
        UNWIND [{a: 1, b: 2}, {a: 2, b: 1}, {a: 2, b: 1}] AS r
        MATCH (a:A {id: r.a}), (b:A {id: r.b})
        MERGE (a)-[e:R]->(b) ON CREATE SET e.n = 0 ON MATCH SET e.seen = true RETURN a.name, b.name""",
        rows("a1-a2", "a2-a1", "a2-a1"),
        "-a1-R{n=1}->a2", "+a1-R{n=1, seen=true}->a2", "+a2-R{n=0, seen=true}->a1");
  }

  /** The second row looks up the node the MERGE of the first one creates: a MATCH before the MERGE does not see it. */
  @Test
  void aMergeOfTheLabelMatched() {
    assertPin("""
        UNWIND [3, 4] AS k
        MATCH (n:T {id: k}) MERGE (m:T {id: k + 1}) RETURN n.name, m.id""", rows("t3-4"),
        "+T{id=4}");
  }

  @Test
  void aDeleteOfANode() {
    assertPin("""
        UNWIND [1, 3] AS k
        MATCH (n:T {id: k}) DELETE n RETURN k""", rows("1", "3"),
        "-T{id=1, name=t1, v=10}", "-T{id=3, name=t3, v=30}");
  }

  @Test
  void aDeleteOfARelationship() {
    assertPin("""
        UNWIND [1] AS k
        MATCH (a:A {id: k})-[r:R]->(b) DELETE r RETURN b.name""", rows("a2", "a3"),
        "-a1-R{n=1}->a2", "-a1-R{n=2}->a3");
  }

  @Test
  void aDeleteOfANodeWithRelationshipsIsRefused() {
    assertRefused("""
        UNWIND [1] AS k
        MATCH (a:A {id: k}) DELETE a""", "relationships");
  }

  @Test
  void aDetachDelete() {
    assertPin("""
        UNWIND [2] AS k
        MATCH (a:A {id: k}) DETACH DELETE a RETURN k""", rows("2"),
        "-A{id=2, name=a2}", "-a1-R{n=1}->a2", "-a2-R{n=3}->a3");
  }

  /** The nodes deleted are ends of the relationships the later rows walk. */
  @Test
  void aDetachDeleteOfTheNodesExpandedTo() {
    assertPin("""
        MATCH (a:A) WITH a
        MATCH (a)-[:R]->(b) DETACH DELETE b RETURN count(*) AS c""", rows("3"),
        "-A{id=2, name=a2}", "-A{id=3, name=a3}", "-a1-R{n=1}->a2", "-a1-R{n=2}->a3", "-a2-R{n=3}->a3");
  }

  // A write to what the MATCH reads

  @Test
  void aSetOfTheKeyLookedUp() {
    assertPin("""
        UNWIND [1, 2, 3] AS k
        MATCH (n:T {id: k}) SET n.id = k + 1 RETURN k, n.name""", rows("1-t1", "2-t2", "3-t3"),
        "-T{id=1, name=t1, v=10}", "+T{id=2, name=t1, v=10}",
        "-T{id=2, name=t2, v=20}", "+T{id=3, name=t2, v=20}",
        "-T{id=3, name=t3, v=30}", "+T{id=4, name=t3, v=30}");
  }

  @Test
  void aSetOfTheKeyLookedUpWithoutIndex() {
    assertPin("""
        UNWIND [1, 2, 3] AS k
        MATCH (n:U {id: k}) SET n.id = k + 1 RETURN k, n.name""", rows("1-u1", "2-u2", "3-u3"),
        "-U{id=1, name=u1}", "+U{id=2, name=u1}",
        "-U{id=2, name=u2}", "+U{id=3, name=u2}",
        "-U{id=3, name=u3}", "+U{id=4, name=u3}");
  }

  @Test
  void aSetOfAPartOfTheCompositeKeyLookedUp() {
    assertPin("""
        UNWIND [1, 2] AS k
        MATCH (n:C {k1: k}) SET n.k1 = k + 1 RETURN k, n.name""", rows("1-c11", "1-c12", "2-c21"),
        "-C{k1=1, k2=1, name=c11}", "+C{k1=2, k2=1, name=c11}",
        "-C{k1=1, k2=2, name=c12}", "+C{k1=2, k2=2, name=c12}",
        "-C{k1=2, k2=1, name=c21}", "+C{k1=3, k2=1, name=c21}");
  }

  @Test
  void aSetOfThePropertyFiltered() {
    assertPin("""
        UNWIND [1, 2] AS k
        MATCH (n:Q) WHERE n.x IS NULL SET n.x = k RETURN k, n.name""", rows("1-q1", "1-q7", "2-q1", "2-q7"),
        "-Q{id=1, name=q1}", "+Q{id=1, name=q1, x=2}",
        "-Q{id=7, name=q7}", "+Q{id=7, name=q7, x=2}");
  }

  @Test
  void aCreateOfTheLabelMatched() {
    assertPin("""
        UNWIND [3, 4] AS k
        MATCH (n:T {id: k}) CREATE (:T {id: k + 1}) RETURN k""", rows("3"),
        "+T{id=4}");
  }

  @Test
  void aCreateOfTheLabelMatchedWithoutIndex() {
    assertPin("""
        UNWIND [3, 4] AS k
        MATCH (n:U {id: k}) CREATE (:U {id: k + 1}) RETURN k""", rows("3"),
        "+U{id=4}");
  }

  @Test
  void aCreateOfTheLabelMatchedWithoutKey() {
    assertPin("""
        UNWIND [1, 2] AS k
        MATCH (n:Q) CREATE (:Q {of: n.name}) RETURN k, n.name""", rows("1-q1", "1-q7", "2-q1", "2-q7"),
        "+Q{of=q1}", "+Q{of=q1}", "+Q{of=q7}", "+Q{of=q7}");
  }

  @Test
  void aCreateOfTheRelationshipExpanded() {
    assertPin("""
        MATCH (a:A) WITH a
        MATCH (a)-[:R]->(b) CREATE (b)-[:R {n: 0}]->(a) RETURN a.name, b.name""", rows("a1-a2", "a1-a3", "a2-a3"),
        "+a2-R{n=0}->a1", "+a3-R{n=0}->a1", "+a3-R{n=0}->a2");
  }

  @Test
  void aDeleteOfANodeALaterRowMatches() {
    assertPin("""
        UNWIND [1, 1] AS k
        MATCH (n:T {id: k}) DELETE n RETURN k""", rows("1", "1"),
        "-T{id=1, name=t1, v=10}");
  }

  @Test
  void aDeleteOfANodeALaterRowMatchesWithoutIndex() {
    assertPin("""
        UNWIND [1, 1] AS k
        MATCH (n:U {id: k}) DELETE n RETURN k""", rows("1", "1"),
        "-U{id=1, name=u1}");
  }

  // The input rows

  @Test
  void duplicateKeys() {
    assertPin("""
        UNWIND [1, 1, 2] AS k
        MATCH (n:T {id: k}) SET n.v = n.v + 1 RETURN k, n.name""", rows("1-t1", "1-t1", "2-t2"),
        "-T{id=1, name=t1, v=10}", "+T{id=1, name=t1, v=12}",
        "-T{id=2, name=t2, v=20}", "+T{id=2, name=t2, v=21}");
  }

  /** A null matches no node, the ones without the property included. */
  @Test
  void nullAndMissingKeys() {
    assertPin("""
        UNWIND [{id: null}, {id: 99}, {}, {id: 2}] AS r
        MATCH (n:T {id: r.id}) SET n.x = 1 RETURN n.name""", rows("t2"),
        "-T{id=2, name=t2, v=20}", "+T{id=2, name=t2, v=20, x=1}");
  }

  @Test
  void nullAndMissingKeysWithoutIndex() {
    assertPin("""
        UNWIND [{id: null}, {id: 99}, {}, {id: 2}] AS r
        MATCH (n:U {id: r.id}) SET n.x = 1 RETURN n.name""", rows("u2"),
        "-U{id=2, name=u2}", "+U{id=2, name=u2, x=1}");
  }

  @Test
  void noInputRows() {
    assertPin("""
        UNWIND [] AS k
        MATCH (n:T {id: k}) SET n.x = 1 RETURN n.name""", rows());
    assertPin("""
        UNWIND [] AS k
        MATCH (n:Q) CREATE (:N {id: k})""", rows());
  }

  @Test
  void inputOrderIsKept() {
    final String query = "UNWIND [3, 1, 2] AS k MATCH (n:%s {id: k}) SET n.x = k RETURN n.id";
    database.transaction(() -> {
      assertThat(run(query.formatted("T"))).containsExactly("3", "1", "2");
      assertThat(run(query.formatted("U"))).containsExactly("3", "1", "2");
    });
  }

  // The clauses around the MATCH

  /** The LIMIT cuts the rows returned, and none of the writes. */
  @Test
  void aLimitAfterTheWrite() {
    assertPin("""
        UNWIND [1, 2, 3] AS k
        MATCH (n:U {id: k}) SET n.x = k RETURN n.name LIMIT 1""", rows("u1"),
        "-U{id=1, name=u1}", "+U{id=1, name=u1, x=1}",
        "-U{id=2, name=u2}", "+U{id=2, name=u2, x=2}",
        "-U{id=3, name=u3}", "+U{id=3, name=u3, x=3}");
  }

  @Test
  void aWriteAfterAWith() {
    assertPin("MATCH (a:A) WITH a SET a.x = 1", rows(),
        "-A{id=1, name=a1}", "+A{id=1, name=a1, x=1}",
        "-A{id=2, name=a2}", "+A{id=2, name=a2, x=1}",
        "-A{id=3, name=a3}", "+A{id=3, name=a3, x=1}");
  }

  /** The second MATCH reads what the clauses before it wrote. */
  @Test
  void aMatchAfterTheWrite() {
    assertPin("""
        UNWIND [1, 2] AS k
        MATCH (n:T {id: k}) SET n.x = 5 WITH k
        MATCH (m:T {x: 5}) RETURN k, m.name""", rows("1-t1", "1-t2", "2-t1", "2-t2"),
        "-T{id=1, name=t1, v=10}", "+T{id=1, name=t1, v=10, x=5}",
        "-T{id=2, name=t2, v=20}", "+T{id=2, name=t2, v=20, x=5}");
  }

  // What the joins of the optimizer read while the statement writes, compared with the steps

  /**
   * Past its budget a join reads its right side again for each row, after the clauses behind it wrote for the rows before. What a write
   * could add to that read or take from it is kept apart by a barrier, which runs out of the same budget on both paths.
   */
  @Test
  void aJoinPastItsBudgetDoesNotReadWhatTheStatementWrote() {
    final Consumer<Database> smallBudget = db -> {
      fixture(db);
      // fewer than the nodes of each type
      db.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 2L);
    };
    for (final String read : new String[] { "UNWIND range(1, 250) AS k MATCH (n:U {id: k % 4})", "UNWIND range(1, 250) AS k MATCH (n:U)" }) {
      assertPlan(read, read.contains("{id: k % 4}") ? "ValueHashJoin" : "CartesianProduct",
          "right side again per row past the buffer budget");
      for (final String write : new String[] { "SET n.v = coalesce(n.v, 0) + k", "SET n += {v: coalesce(n.v, 0) + k}", "REMOVE n.name",
          "MERGE (n)-[:S]->(q:N {id: 7})" })
        assertSegmentsAgree(smallBudget, read + " " + write);
      for (final String write : new String[] { "CREATE (:U {id: k % 4})", "SET n:T", "WITH k, n WHERE n.v IS NULL SET n.v = k" })
        assertVerdict(Verdict.BOTH_FAILED, smallBudget, read + " " + write);
    }
    assertVerdict(Verdict.BOTH_FAILED, smallBudget, "UNWIND range(1, 250) AS k MATCH (n:U {id: k % 4}) SET n.id = n.id + 1");
  }

  /** The planner expects one row of (a)-[:R]->(m), and there are two: the join reads its right side again for the second one. */
  @Test
  void aSecondLeftRowWhereOneWasExpected() {
    final Consumer<Database> manyNodes = db -> {
      fixture(db);
      db.transaction(() -> {
        for (int i = 0; i < 300; i++)
          db.newVertex("U").set("id", 2 + i % 2).set("name", "u-" + i).save();
      });
    };
    for (final String read : new String[] { "WITH 1 AS k MATCH (a:A {id: 1})-[:R]->(m), (n:U)",
        "WITH 1 AS k MATCH (a:A {id: 1})-[:R]->(m), (n:U {id: m.id})" }) {
      assertPlan(read, read.contains("m.id") ? "ValueHashJoin" : "CartesianProduct", "one input row");
      for (final String write : new String[] { "SET n.v = coalesce(n.v, 0) + m.id", "SET n.id = n.id + 1 RETURN count(*)",
          "CREATE (:U {id: 2}) RETURN count(*)", "MERGE (n)-[:S]->(q:N {id: 7})", "DETACH DELETE n RETURN count(*)" })
        assertSegmentsAgree(manyNodes, read + " " + write);
    }
  }

  /** The entry of a node moves ahead of the walk of its prefix, on a later row too. */
  @Test
  void aSeekOfThePrefixOfAnIndexTheStatementWrites() {
    final Consumer<Database> manyKeys = db -> {
      fixture(db);
      db.transaction(() -> {
        for (int i = 3; i < 200; i++)
          db.newVertex("C").set("k1", 1).set("k2", i).set("name", "c1-" + i).save();
      });
    };
    for (final String read : new String[] { "UNWIND [1, 2, 1] AS k MATCH (n:C {k1: k})", "UNWIND [1, 2] AS k MATCH (n:C {k1: 1})" })
      for (final String write : new String[] { "SET n.k2 = n.k2 + 1000", "SET n.k2 = 1000 - n.k2 RETURN k, n.name", "SET n += {k2: k}",
          "REMOVE n.k2" })
        assertSegmentsAgree(manyKeys, read + " " + write);
    // the map of the row holds the key looked up, so nothing keeps the write behind the read
    assertSegmentsAgree(manyKeys, "UNWIND [{k1: 1, k2: 500}, {k1: 1, k2: 600}] AS r MATCH (n:C {k1: r.k1}) SET n += r");
    assertSegmentsAgree(manyKeys, "UNWIND [{k1: 1}, {k1: 1}, {k1: 2}] AS r MATCH (n:C {k1: r.k1}) SET n = r");
  }

  /** The seek of several types reads the whole key alone: a prefix walks the types. */
  @Test
  void aSeekOfSeveralTypesWhoseIndexTheStatementWrites() {
    for (final String read : new String[] { "MATCH (n:C|T {k1: k % 3})", "MATCH (n:C|T {k1: k % 3, k2: 1})", "MATCH (n:T|Q {id: k % 4})",
        "MATCH (n {id: k % 4})", "MATCH (n:T) WHERE n.id IN [k % 4, k % 3 + 1]" })
      for (final String write : new String[] { "SET n.k2 = 1", "SET n.k2 = n.k2 + 10 RETURN k, n.name", "SET n.k1 = n.k1 + 1 RETURN k",
          "SET n.v = coalesce(n.v, 0) + k", "CREATE (:T {k1: k % 3, k2: 1}) RETURN count(*)", "DELETE n RETURN k" })
        assertSegmentsAgree(CypherMatchInputRowsWriteTest::withoutRelationships, "UNWIND range(1, 250) AS k " + read + " " + write);
  }

  /** A key the index cannot be asked with walks the label for that row, as a row does whose index went stale. */
  @Test
  void aWalkOfTheLabelInPlaceOfASeek() {
    final String read = "UNWIND range(1, 250) AS k MATCH (n:T {id: CASE k % 5 WHEN 0 THEN [1] WHEN 1 THEN true ELSE k % 5 - 1 END})";
    assertPlan(read, "IndexNestedLoopJoin(n:T)");
    for (final String write : new String[] { "SET n.v = n.v + 1", "SET n.id = n.id + 10 RETURN n.name",
        "CREATE (:T {name: 'new'}) RETURN count(*)", "DELETE n RETURN k", "SET n:L RETURN n.name" })
      assertSegmentsAgree(CypherMatchInputRowsWriteTest::fixture, read + " " + write);
  }

  /** The rows a join buffered hold the nodes as they were before the clauses behind it wrote them for the rows before. */
  @Test
  void bufferedRecordsChangedByASet() {
    for (final String read : new String[] { "UNWIND range(1, 250) AS k MATCH (n:U {id: k % 4}), (m:U {id: (k + 1) % 4})",
        "UNWIND range(1, 50) AS k MATCH (n:U {id: k % 4}), (m:U)", "UNWIND range(1, 250) AS k MATCH (n:T {id: k % 4}), (m:U {id: k % 3})" })
      for (final String write : new String[] { "SET n.v = coalesce(n.v, 0) + k", "SET m.v = coalesce(m.v, 0) + k RETURN k, n.v, m.v",
          "CREATE (:N {id: n.id}) SET n.v = coalesce(n.v, 0) + 1", "CREATE (n)-[:S]->(:N) SET n.v = COUNT { (n)-[:S]->() }" })
        assertSegmentsAgree(CypherMatchInputRowsWriteTest::fixture, read + " " + write);
  }

  /** Past 10,000 rows a buffer holds the addresses of the nodes, when the statement only adds, and reads them again. */
  @Test
  @Tag("slow")
  void aBufferThatReadsItsRecordsAgain() {
    final Consumer<Database> manyNodes = db -> {
      fixture(db);
      db.transaction(() -> {
        for (int i = 0; i < RowBuffer.DEFAULT_COMPACT_AFTER_ROWS; i++)
          db.newVertex("U").set("id", 10 + i).set("name", "u").save();
      });
    };
    assertSegmentsAgree(manyNodes, "UNWIND [1, 2] AS k MATCH (n:U) CREATE (n)-[:S {n: k}]->(:N {id: n.id})");
    assertSegmentsAgree(manyNodes, "UNWIND [1, 2] AS k MATCH (n:U) SET n.v = coalesce(n.v, 0) + k");
  }

  /**
   * An analytical view holds the nodes as they were when it was built: the plan of a statement that writes walks the relationships
   * themselves, and answers with the view what the steps answer without one.
   */
  @Test
  void anAnalyticalViewIsNotReadWhileTheStatementWrites() {
    final Consumer<Database> withView = db -> {
      chain(db);
      GraphAnalyticalView.builder(db).withName("view15799").withEdgeTypes("R", "S").withProperties("id", "v").build();
      assertThat(GraphTraversalProviderRegistry.findProvider(db, "R", "S")).isNotNull();
    };
    final SoftAssertions softly = new SoftAssertions();
    for (final String query : new String[] {
        // the plan starts from the end of the pattern, so the node it reaches is not the one the steps reach
        "UNWIND range(1, 250) AS k MATCH (a)-[:R]->(n:A {id: 10 + k % 12}) SET n.v = 1000 + n.id + 0 * a.v CREATE (:N {id: a.v})",
        "UNWIND range(1, 250) AS k MATCH (a)-[:R]->(n:A {id: 10 + k % 12}) SET n.v = 1000 + n.id + 0 * a.v WITH a, n RETURN sum(a.v)",
        "UNWIND range(1, 250) AS k MATCH (a)-[:R]->(n:A {id: 10 + k % 12}) SET n.v = 1000 + n.id CREATE (:N {id: a.v})",
        "UNWIND range(1, 250) AS k MATCH (a)-[:R]->(n:A {id: 10 + k % 12}) SET n.v = 1000 + n.id WITH a, n RETURN sum(a.v)",
        "MATCH (n:A), (a:A) WITH n, a, 1 AS k MATCH (a)-[:R]->(n) SET a.v = 1000 + n.id RETURN a.id, a.v, n.v",
        // several hops of one direction
        "MATCH (z:A {id: 10}) WITH z MATCH (z)-[:R]->(n)-[:S]->(a) SET a.v = 1",
        "MATCH (z:A {id: 10}) WITH z MATCH (z)-[:R]->(n)-[:S]->(a) SET a += {v: 1}",
        "MATCH (z:A {id: 10}) WITH z MATCH (z)-[:R]->(n)-[:S]->(a) SET a:L",
        "MATCH (z:A {id: 10}) WITH z MATCH (z)-[:R]->(n)-[:S]->(a) REMOVE a.v",
        "UNWIND [1, 2] AS k MATCH (a:A)-[:R]->(m)-[:S]->(n) WHERE a.id > 9 SET a.v = n.v + k RETURN a.v, n.v",
        "UNWIND [1, 2] AS k MATCH (a:A)-[:R]->(m)-[:R]->(n) WHERE a.id > 9 SET a.v = n.v + k RETURN a.v, n.v",
        // every MATCH of the statement is in the one segment
        "MATCH (a:A)-[:R]->(m)-[:S]->(n) WITH a, n, m SET n.v = 1000 + n.id + 0 * m.v RETURN a.v, n.v, m.v",
        "MATCH (a:A)-[:R]->(n) WHERE a.id > 9 WITH a, n SET a.v = n.v + 1 RETURN a.v, n.v",
        "MATCH (a:A)-[:R]->(m)-[:S]->(n) WITH a, n, m SET n.v = 1000 + n.id RETURN a.v, n.v, m.v",
        "MATCH (a:A)-[:R]->(n) WITH a, n SET n.v = 1000 + n.id RETURN a.v, n.v",
        // one hop, with a relationship no clause reads and with one of any length
        "UNWIND [1, 2] AS k MATCH (a:A)-[r:R]->(n) WHERE a.id > 9 SET a.v = n.v + k RETURN a.v, n.v",
        "MATCH (a:A) WHERE a.id > 9 WITH a, 1 AS k MATCH (a)-[:R*1..2]->(n) SET a.v = 7 RETURN DISTINCT a.v, n.id" }) {
      final Outcome outcome = BothPaths.compareWritesBySegments(withView, CypherMatchInputRowsWriteTest::chain, query, Map.of());
      softly.assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isEqualTo(Verdict.AGREE);
    }
    softly.assertAll();
  }

  /** Nothing keeps a DELETE behind a WITH from the reads of the rows after it: such a statement keeps its steps. */
  @Test
  void aDeleteBehindAWithKeepsTheSteps() {
    for (final String read : new String[] { "MATCH (n:T {id: k % 4})", "MATCH (n:U {id: k % 4})", "MATCH (n:U) WHERE n.id = k % 4" })
      for (final String write : new String[] { "WITH n, k DELETE n RETURN count(*)", "WITH n AS m, k DETACH DELETE m RETURN k",
          "WITH n, k DELETE n CREATE (:N {id: k})", "WITH n, k UNWIND [1] AS x DELETE n RETURN count(*)" })
        assertThat(BothPaths.compareWritesBySegments(CypherMatchInputRowsWriteTest::withoutRelationships,
            "UNWIND range(1, 250) AS k " + read + " " + write, Map.of()).verdict()).as(read + " " + write).isEqualTo(Verdict.NOT_OPTIMIZED);
  }

  /** What a body writes for a row is met by the rows the steps read after it: such a statement keeps its steps. */
  @Test
  void aWriteInABodyKeepsTheSteps() {
    for (final String write : new String[] { "FOREACH (x IN [n] | DETACH DELETE x) RETURN k", "CALL (n) { DETACH DELETE n } RETURN k",
        "SET n.x = own.body(k)" })
      assertThat(BothPaths.compareWritesBySegments(CypherMatchInputRowsWriteTest::fixture,
          "UNWIND range(1, 250) AS k MATCH (n:U {id: k % 4}) " + write, Map.of()).verdict()).as(write).isEqualTo(Verdict.NOT_OPTIMIZED);
  }

  /**
   * The rows of a statement and what it changes in the graph, then the comparison of the two paths, each on a graph of its own.
   *
   * @param changes a line with a minus for each node or relationship as it was, with a plus as it is now
   */
  private void assertPin(final String query, final List<String> rows, final String... changes) {
    final List<String> before = graph();
    database.transaction(() -> assertThat(run(query)).as(query).containsExactlyInAnyOrderElementsOf(rows));
    assertThat(changes(before, graph())).as(query).containsExactlyInAnyOrder(changes);
    assertPaths(query);
  }

  /** A statement that fails with the message given, and leaves the graph as it was. */
  private void assertRefused(final String query, final String message) {
    final List<String> before = graph();
    assertThatThrownBy(() -> database.transaction(() -> run(query))).as(query).hasStackTraceContaining(message);
    assertThat(changes(before, graph())).as(query).isEmpty();
    assertPaths(query);
  }

  /** The optimizer does not plan these statements yet: the comparison is with the plans they get once it does. */
  private static void assertPaths(final String query) {
    final Outcome outcome = BothPaths.compareWrites(CypherMatchInputRowsWriteTest::fixture, query, Map.of());
    assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isEqualTo(Verdict.NOT_OPTIMIZED);
    final Outcome bySegments = BothPaths.compareWritesBySegments(CypherMatchInputRowsWriteTest::fixture, query, Map.of());
    assertThat(bySegments.verdict()).as("%s: %s", query, bySegments.detail())
        .isIn(Verdict.AGREE, Verdict.COUNT_ONLY, Verdict.BOTH_FAILED);
  }

  /** The segments of the statement run on the optimizer return the rows of the steps and leave the same graph. */
  private static void assertSegmentsAgree(final Consumer<Database> fixture, final String query) {
    assertVerdict(Verdict.AGREE, fixture, query);
  }

  private static void assertVerdict(final Verdict verdict, final Consumer<Database> fixture, final String query) {
    final Outcome outcome = BothPaths.compareWritesBySegments(fixture, query, Map.of());
    assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isEqualTo(verdict);
  }

  /** The plan of a pattern, read from a statement that only returns it. */
  private void assertPlan(final String read, final String... operators) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + read + " RETURN n")) {
      assertThat(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).as(read).contains(operators);
    }
  }

  private static List<String> rows(final String... rows) {
    return List.of(rows);
  }

  /** Runs a statement and returns its rows, each one as its values joined by a dash, in the order of its columns, a node as its line. */
  private List<String> run(final String query) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final List<String> values = new ArrayList<>();
        for (final String column : row.getPropertyNames())
          values.add(row.getProperty(column) instanceof Vertex vertex ? line(vertex) : String.valueOf(row.<Object>getProperty(column)));
        rows.add(String.join("-", values));
      }
    }
    return rows;
  }

  /** The lines of the graph before that are not in it after, with a minus, and the ones that are new, with a plus. */
  private static List<String> changes(final List<String> before, final List<String> after) {
    final List<String> gone = new ArrayList<>(before);
    final List<String> changes = new ArrayList<>();
    for (final String line : after)
      if (!gone.remove(line))
        changes.add("+" + line);
    for (final String line : gone)
      changes.add("-" + line);
    return changes;
  }

  /** A line for each node, its labels and properties, and for each relationship, its type and properties between the names of its ends. */
  private List<String> graph() {
    final List<String> lines = new ArrayList<>();
    database.getSchema().getTypes().forEach(type -> {
      for (final Iterator<Record> records = database.iterateType(type.getName(), false); records.hasNext(); ) {
        final Record record = records.next();
        if (record instanceof Vertex vertex)
          lines.add(line(vertex));
        else if (record instanceof Edge edge)
          lines.add(edge.getOutVertex().getString("name") + "-" + edge.getTypeName() + new TreeMap<>(edge.propertiesAsMap()) + "->"
              + edge.getInVertex().getString("name"));
      }
    });
    return lines;
  }

  private static String line(final Vertex vertex) {
    return String.join(":", Labels.getLabels(vertex)) + new TreeMap<>(vertex.propertiesAsMap());
  }

  /** The fixture with no relationship, so that every node can be deleted. */
  private static void withoutRelationships(final Database database) {
    fixture(database);
    database.transaction(() -> database.command("sql", "DELETE FROM R").close());
  }

  /** The fixture with 150 more nodes of A, each joined to the next by an R and by an S. */
  private static void chain(final Database database) {
    fixture(database);
    // a view holds the values of the properties the schema declares
    database.command("sql", "CREATE PROPERTY A.v INTEGER");
    database.transaction(() -> {
      MutableVertex previous = null;
      for (int i = 10; i < 160; i++) {
        final MutableVertex node = database.newVertex("A").set("id", i).set("name", "a" + i).set("v", i).save();
        if (previous != null) {
          previous.newEdge("R", node).set("n", i).save();
          previous.newEdge("S", node).set("n", i).save();
        }
        previous = node;
      }
    });
  }

  private static void fixture(final Database database) {
    for (final String type : new String[] { "T", "U", "Q", "A", "N" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
    }
    for (final String type : new String[] { "T", "Q", "A" })
      database.command("sql", "CREATE INDEX ON " + type + " (id) UNIQUE");
    database.command("sql", "CREATE VERTEX TYPE C");
    database.command("sql", "CREATE PROPERTY C.k1 INTEGER");
    database.command("sql", "CREATE PROPERTY C.k2 INTEGER");
    database.command("sql", "CREATE INDEX ON C (k1, k2) NOTUNIQUE");
    database.command("sql", "CREATE EDGE TYPE R");
    database.command("sql", "CREATE EDGE TYPE S");
    database.transaction(() -> {
      final MutableVertex[] as = new MutableVertex[4];
      for (int i = 1; i <= 3; i++) {
        database.newVertex("T").set("id", i).set("name", "t" + i).set("v", i * 10).save();
        database.newVertex("U").set("id", i).set("name", "u" + i).save();
        as[i] = database.newVertex("A").set("id", i).set("name", "a" + i).save();
      }
      database.newVertex("T").set("name", "t").save();
      database.newVertex("U").set("name", "u").save();
      database.newVertex("C").set("k1", 1).set("k2", 1).set("name", "c11").save();
      database.newVertex("C").set("k1", 1).set("k2", 2).set("name", "c12").save();
      database.newVertex("C").set("k1", 2).set("k2", 1).set("name", "c21").save();
      database.newVertex("Q").set("id", 1).set("name", "q1").save();
      database.newVertex("Q").set("id", 7).set("name", "q7").save();
      as[1].newEdge("R", as[2]).set("n", 1).save();
      as[1].newEdge("R", as[3]).set("n", 2).save();
      as[2].newEdge("R", as[3]).set("n", 3).save();
    });
  }
}
