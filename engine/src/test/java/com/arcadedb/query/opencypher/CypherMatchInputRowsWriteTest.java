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
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.Record;
import com.arcadedb.event.AfterRecordUpdateListener;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.query.opencypher.executor.operators.RowBuffer;
import com.arcadedb.query.opencypher.paths.BothPaths;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.opencypher.paths.Outcome;
import com.arcadedb.query.opencypher.paths.Verdict;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.opencypher.procedures.CypherProcedureRegistry;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A {@code MATCH} that receives input rows in a statement that writes, such as
 * {@code UNWIND $rows AS r MATCH (n:T {id: r.id}) SET n.x = r.x} (#15799): the rows it returns and the graph it leaves, pinned as
 * literals before that shape moved from the legacy steps to the optimizer, and the same on both. Each expected row is the values of the
 * row joined by a dash, in the order of the RETURN columns. The graph is pinned as what the statement changed: a line with a minus for
 * each node or relationship that is no longer as it was, a line with a plus for each one as it is now.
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
@Timeout(value = CypherMatchInputRowsWriteTest.HANG_DETECTOR_MINUTES, unit = TimeUnit.MINUTES,
    threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class CypherMatchInputRowsWriteTest extends TestHelper {
  /**
   * A write that feeds the read of its own statement may never end, in a loop that answers no interrupt: each test runs on a thread of
   * its own, so that it fails and the others still run. A hang detector, some ninety times what the slowest of them takes, not a latency
   * bound: an endless CREATE fills the heap of the JVM within a few minutes, and nothing is reported after that.
   */
  static final int HANG_DETECTOR_MINUTES = 2;

  /** A clause that keeps every MATCH of a statement on the steps. */
  private static final String ON_THE_STEPS = LegacySteps.FIRST_CLAUSE;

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
  void aCreateInTheRangeMatched() {
    assertPin("""
        UNWIND [1, 2] AS k
        MATCH (n:T) WHERE n.id > 1 CREATE (:T {id: n.id + 10 * k}) RETURN k, n.name""", rows("1-t2", "1-t3", "2-t2", "2-t3"),
        "+T{id=12}", "+T{id=13}", "+T{id=22}", "+T{id=23}");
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

  /** A plan that is run again answers from the parameters and the graph it finds then. */
  @Test
  void aStatementRunAgainWithOtherParameters() {
    final String query = "UNWIND $ids AS k MATCH (n:T {id: k}) SET n.v = n.v + $add RETURN n.name + n.v AS r";
    for (final int id : new int[] { 1, 2, 1 })
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query, Map.of("ids", List.of(id), "add", id))) {
          assertThat(rs.stream().map(row -> row.<String>getProperty("r")).toList()).hasSize(1);
        }
      });
    assertThat(run("MATCH (n:T) WHERE n.id < 3 RETURN n.name, n.v")).containsExactlyInAnyOrder("t1-12", "t2-22");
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

  @Test
  void severalMerges() {
    assertPin("""
        UNWIND [1, 1] AS k
        MATCH (n:U {id: k}) MERGE (a:N {id: k}) MERGE (n)-[:S]->(a)
        MERGE (b:N {id: k + 1}) RETURN n.name, b.id""", rows("u1-2", "u1-2"),
        "+N{id=1}", "+N{id=2}", "+u1-S{}->null");
  }

  @Test
  void aMergeBeforeADelete() {
    assertPin("""
        UNWIND [1, 3, 1] AS k
        MATCH (n:T {id: k}) MERGE (c:N {id: n.v}) DELETE n RETURN k, c.id""", rows("1-10", "3-30", "1-10"),
        "-T{id=1, name=t1, v=10}", "-T{id=3, name=t3, v=30}", "+N{id=10}", "+N{id=30}");
    assertPin("""
        MATCH (a:A) WITH a
        MATCH (a)-[r:R]->(b) MERGE (c:N {id: b.id}) DELETE r RETURN a.name, b.name, c.id""", rows("a1-a2-2", "a1-a3-3", "a2-a3-3"),
        "-a1-R{n=1}->a2", "-a1-R{n=2}->a3", "-a2-R{n=3}->a3", "+N{id=2}", "+N{id=3}");
  }

  @Test
  void aMergeAfterADelete() {
    assertPin("""
        UNWIND [1, 1] AS k
        MATCH (n:U {id: k}) DELETE n MERGE (c:N {id: k}) RETURN k, c.id""", rows("1-1", "1-1"),
        "-U{id=1, name=u1}", "+N{id=1}");
    assertPin("""
        WITH 2 AS k
        MATCH (a:A {id: k}) DETACH DELETE a MERGE (c:N {id: k}) RETURN c.id""", rows("2"),
        "-A{id=2, name=a2}", "-a1-R{n=1}->a2", "-a2-R{n=3}->a3", "+N{id=2}");
  }

  @Test
  void aUnionOfStatementsThatWrite() {
    assertPin("""
        UNWIND [1] AS k MATCH (n:T {id: k}) SET n.x = k RETURN n.name AS name
        UNION ALL
        UNWIND [2] AS k MATCH (n:U {id: k}) SET n.x = k RETURN n.name AS name""", rows("t1", "u2"),
        "-T{id=1, name=t1, v=10}", "+T{id=1, name=t1, v=10, x=1}",
        "-U{id=2, name=u2}", "+U{id=2, name=u2, x=2}");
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

  /** The write ahead of a MATCH that finds nothing is made all the same: the rows of the clauses before it are read to the end. */
  @Test
  void aMatchAfterTheWriteThatFindsNothing() {
    for (final String read : new String[] { "MATCH (m:N)", "MATCH (m:N {id: k})" }) {
      assertPin("UNWIND [1, 2] AS k MATCH (n:T {id: k}) SET n.x = 5 + k WITH k " + read + " RETURN k, m.name", List.of(),
          "-T{id=1, name=t1, v=10}", "+T{id=1, name=t1, v=10, x=6}",
          "-T{id=2, name=t2, v=20}", "+T{id=2, name=t2, v=20, x=7}");
      database.transaction(() -> run("MATCH (n:T) REMOVE n.x"));
    }
  }

  /**
   * The input rows are read to their end whether or not the pattern matches anything, so an error of one of them refuses the
   * statement: nothing of what the clauses behind the MATCH create stays.
   */
  @Test
  void anErrorOfTheInputRowsIsRaisedWhenNothingMatches() {
    final String[][] inputs = { { "LOAD CSV WITH HEADERS FROM 'file:///no/such/file15799.csv' AS row WITH toInteger(row.id) AS k", "file15799" },
        { "UNWIND [1, 0] AS d WITH 1 / d AS k", "/ by zero" },
        { "UNWIND range(1, 300) AS i WITH 1 / (250 - i) AS k", "/ by zero" },
        { "MATCH (t:T) WITH 1 / (t.id - 2) AS k", "/ by zero" } };
    for (final String[] input : inputs)
      for (final String read : new String[] {
          "MATCH (m:N {id: k})", "MATCH (m:N)", "MATCH (m:T {id: 77})", "MATCH (m:U {id: 77})", "MATCH (m:T) WHERE false",
          "MATCH (m:T {id: k}) WHERE 1 = 2", "MATCH (m:N)-[:R]->(o)", "MATCH (m:T), (o:N)", "MATCH (m:T) MATCH (o:N {id: k})",
          // an index asked for the key of each row reads them all by itself
          "MATCH (m:T {id: k})" })
        for (final String write : new String[] { "SET m.x = 1", "WITH count(*) AS c CREATE (:U {id: 100 + c})" })
          assertRefused(input[0] + " " + read + " " + write, input[1]);
    assertRefused("LOAD CSV WITH HEADERS FROM 'file:///no/such/file15799.csv' AS row MATCH (m:N {id: toInteger(row.id)}) SET m.x = 1",
        "file15799");
  }

  /** The same where the other side costs more to read than the input: the join has read a row of the input when it finds it empty. */
  @Test
  void anErrorOfTheInputRowsIsRaisedWhenNothingMatchesInALargeType() {
    final Consumer<Database> large = db -> {
      fixture(db);
      db.getSchema().createVertexType("L");
      db.transaction(() -> {
        for (int i = 0; i < 1000; i++)
          db.newVertex("L").set("id", i).save();
      });
    };
    for (final String read : new String[] { "MATCH (m:L {id: -1})", "MATCH (m:L {id: -k})", "MATCH (m:L) WHERE m.id = -k", "MATCH (m:L) WHERE m.id < 0" })
      for (final String write : new String[] { "SET m.x = 1", "WITH count(*) AS c CREATE (:U {id: 100 + c})" })
        assertVerdict(Verdict.BOTH_FAILED, large, "UNWIND [1, 1, 0] AS d WITH 1 / d AS k " + read + " " + write);
  }

  /** A run that ends early lets the runs before it reach the end of their input too. */
  @Test
  void anErrorOfTheInputRowsIsRaisedThroughSeveralRuns() {
    for (final String reads : new String[] { "MATCH (m:N {id: k}) WITH m, k MATCH (o:T {id: k})", "MATCH (m:T) WITH m, k MATCH (o:N)",
        "MATCH (m:T) WHERE false WITH m, k MATCH (o:N) WHERE false", "MATCH (m:T {id: 1}) WITH m, k MATCH (o:N {id: k}) WITH m, o MATCH (p:N)" })
      for (final String write : new String[] { "SET m.x = 1", "WITH count(*) AS c CREATE (:U {id: 100 + c})" })
        assertRefused("UNWIND [1, 0] AS d WITH 1 / d AS k " + reads + " " + write, "/ by zero");
  }

  /**
   * A LIMIT that stops reading before the run ends leaves the rest of its input unread. The steps read a batch of rows ahead, so they
   * may meet an error the optimizer does not reach; never the other way round.
   */
  @Test
  void aLimitReadsNoMoreOfTheInputThanTheSteps() {
    for (final String input : new String[] { "UNWIND [1, 2, 0] AS d WITH 1 / d AS k", "UNWIND range(1, 400) AS i WITH 1 / (350 - i) + i AS k" })
      for (final String read : new String[] { "MATCH (m:T {id: 1})", "MATCH (m:T)", "MATCH (m:N)", "MATCH (m:T {id: k})", "MATCH (m:T) WHERE false" })
        for (final String limit : new String[] { "WITH m LIMIT 0", "WITH m LIMIT 1", "WITH m LIMIT 2", "WITH m, k LIMIT 1 MATCH (o:N)" }) {
          final String query = input + " " + read + " " + limit + " SET m.x = 1";
          final Outcome outcome = BothPaths.compareWrites(CypherMatchInputRowsWriteTest::fixture, query, Map.of());
          assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail())
              .isIn(Verdict.AGREE, Verdict.COUNT_ONLY, Verdict.BOTH_FAILED, Verdict.LEGACY_FAILED);
        }
  }

  /** The plan is reused, and what one execution read or left unread of its input says nothing about the next. */
  @Test
  void aReusedPlanReadsTheInputOfEachExecutionToItsEnd() {
    final String query = "UNWIND $rows AS d WITH 1 / d AS k MATCH (m:N {id: k}) WITH count(*) AS c CREATE (:U {id: 100 + c})";
    for (int i = 0; i < 3; i++) {
      final List<String> before = graph();
      assertThatThrownBy(() -> database.transaction(() -> run(query, Map.of("rows", List.of(1, 0))))).hasStackTraceContaining("/ by zero");
      assertThat(changes(before, graph())).isEmpty();
      database.transaction(() -> run(query, Map.of("rows", List.of(1, 2))));
      assertThat(changes(before, graph())).containsExactly("+U{id=100}");
    }
    assertThat(BothPaths.compareWrites(CypherMatchInputRowsWriteTest::fixture, query, Map.of("rows", List.of(1, 0))).verdict())
        .isEqualTo(Verdict.BOTH_FAILED);
  }

  /** The rows before the error were written when it came, and nothing of the statement stays: neither on its own nor in a transaction. */
  @Test
  void anErrorAfterSomeRowsLeavesTheGraphAsItWas() {
    final AtomicInteger written = new AtomicInteger();
    final AfterRecordUpdateListener listener = record -> written.incrementAndGet();
    for (final String type : new String[] { "T", "U" }) {
      final String query = "UNWIND [1, 2, 3] AS k MATCH (n:%s {id: k}) SET n.x = 10 / (3 - k)".formatted(type);
      final List<String> before = graph();
      written.set(0);
      database.getEvents().registerListener(listener);
      try {
        assertThatThrownBy(() -> run(query)).as(query).hasStackTraceContaining("/ by zero");
      } finally {
        database.getEvents().unregisterListener(listener);
      }
      assertThat(written).as(query).hasValue(2);
      assertThat(graph()).as(query).containsExactlyInAnyOrderElementsOf(before);

      // the transaction goes on, with what it wrote before the statement
      database.transaction(() -> {
        run("CREATE (:N {name: '%s'})".formatted(type));
        assertThatThrownBy(() -> run(query)).as(query).hasStackTraceContaining("/ by zero");
      });
      assertThat(changes(before, graph())).as(query).containsExactly("+N{name=%s}".formatted(type));
      assertRefused(query, "/ by zero");
    }
  }

  /** The first row holds a node that the second row writes, and answers it as written. */
  @Test
  void aNodeWrittenForALaterRowIsAnsweredAsWritten() {
    for (final String type : new String[] { "T", "U" })
      database.transaction(() -> assertThat(run("""
          UNWIND [1, 2] AS k
          MATCH (n:%s {id: k}), (m:%s {id: 3 - k}) SET m.x = k * 10 RETURN n.id, n.x""".formatted(type, type))).as(type)
          .containsExactlyInAnyOrder("1-20", "2-10"));
  }

  // The user

  /**
   * A user without read permission on the type gets the same answer as on the steps, whatever joins the MATCH onto the rows: the
   * same rows and the same graph, or the same refusal and the graph as it was.
   */
  @Test
  void aUserWithoutReadPermissionOnTheTypeGetsTheSameAnswerAsOnTheSteps() {
    final DatabaseFactory secured = new DatabaseFactory(getDatabasePath() + "-acl").setSecurity(db -> {
    });
    final Database restricted = secured.create();
    try {
      fixture(restricted);
      restricted.command("sql", "CREATE VERTEX TYPE V");
      restricted.transaction(() -> {
        for (int i = 1; i <= 3; i++)
          restricted.newVertex("V").set("id", i).set("name", "v" + i).save();
      });
      final String denied = restricted.query("sql", "SELECT @rid.asString() AS rid FROM U WHERE id = 1").next().getProperty("rid");
      final String allowed = restricted.query("sql", "SELECT @rid.asString() AS rid FROM Q WHERE id = 1").next().getProperty("rid");
      CypherMatchLookupByRowValueTest.deny(restricted, "T", "U");
      final SecurityDatabaseUser user = DatabaseContext.INSTANCE.getContext(restricted.getDatabasePath()).getCurrentUser();
      record Read(String clauses, String operator, boolean refused) {
      }
      for (final Read read : List.of(//
          new Read("UNWIND [1, 9] AS k MATCH (n:T {id: k})", "IndexNestedLoopJoin", true),//
          new Read("UNWIND [1, 9] AS k MATCH (n:Q {id: k})", "IndexNestedLoopJoin", false),//
          new Read("UNWIND [1, 9] AS k MATCH (n:U {id: k})", "ValueHashJoin", true),//
          new Read("UNWIND [1, 9] AS k MATCH (n:V {id: k})", "ValueHashJoin", false),//
          new Read("UNWIND [1, 9] AS k MATCH (n:U)", "CartesianProduct", true),//
          new Read("UNWIND [1, 9] AS k MATCH (n:Q)", "CartesianProduct", false),//
          new Read("UNWIND [1, 9] AS k MATCH (n:T|Q {id: k})", "MultiTypeIndexNestedLoopJoin", true),//
          new Read("UNWIND [1, 9] AS k MATCH (n:Q|A {id: k})", "MultiTypeIndexNestedLoopJoin", false),//
          new Read("UNWIND ['" + denied + "'] AS k MATCH (n) WHERE elementId(n) = k", "IdNestedLoopJoin", false),//
          new Read("UNWIND ['" + denied + "'] AS k MATCH (n:Q) WHERE elementId(n) = k", "IdNestedLoopJoin", false),//
          new Read("UNWIND ['" + allowed + "'] AS k MATCH (n:Q) WHERE elementId(n) = k", "IdNestedLoopJoin", false),//
          new Read("MATCH (n:T) WITH n, 1 AS k", "NodeByLabelScan", true),//
          new Read("MATCH (n:Q) WITH n, 1 AS k", "NodeByLabelScan", false),//
          new Read("MATCH (a:A) WITH a, 1 AS k MATCH (a)-[:R]->(n:T)", "Expand", true),//
          new Read("MATCH (a:A) WITH a, 1 AS k MATCH (a)-[:R]->(n:A)", "Expand", false)))
        for (final String write : new String[] { "SET n.x = k RETURN n.name", "CREATE (:N {id: 5, name: n.name}) RETURN n.name",
            "DETACH DELETE n RETURN k" }) {
          final String query = read.clauses() + " " + write;
          // the clause ahead of the MATCH keeps the statement on the steps
          final String onTheSteps = LegacySteps.FIRST_CLAUSE + query;
          DatabaseContext.INSTANCE.getContext(restricted.getDatabasePath()).setCurrentUser(null);
          assertThat(explain(restricted, query)).as(query).contains(read.operator());
          assertThat(explain(restricted, onTheSteps)).as(query).contains("Using Traditional Execution");

          final List<String> answer = answer(restricted, user, query);
          assertThat(answer).as(query).isEqualTo(answer(restricted, user, onTheSteps));
          assertThat(answer.getFirst().startsWith("refused")).as("%s: %s", query, answer.getFirst()).isEqualTo(read.refused());
        }
    } finally {
      DatabaseContext.INSTANCE.getContext(restricted.getDatabasePath()).setCurrentUser(null);
      restricted.drop();
      secured.close();
    }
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
        assertPathsAgree(smallBudget, read + " " + write);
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
        assertPathsAgree(manyNodes, read + " " + write);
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
      // the first write turns the entries round, so a node served twice gets its old key back and the statement ends
      for (final String write : new String[] { "SET n.k2 = 1000 - n.k2 RETURN k, n.name", "SET n.k2 = n.k2 + 1000", "SET n += {k2: k}",
          "REMOVE n.k2" })
        assertPathsAgree(manyKeys, read + " " + write);
    // the map of the row holds the key looked up, so nothing keeps the write behind the read
    assertPathsAgree(manyKeys, "UNWIND [{k1: 1, k2: 500}, {k1: 1, k2: 600}] AS r MATCH (n:C {k1: r.k1}) SET n += r");
    assertPathsAgree(manyKeys, "UNWIND [{k1: 1}, {k1: 1}, {k1: 2}] AS r MATCH (n:C {k1: r.k1}) SET n = r");
  }

  /** More nodes under the prefix than the steps read at once: each of the two input rows meets every one of them, on both paths. */
  @Test
  void everyInputRowMeetsEveryNodeOfAPrefixTheStatementWrites() {
    final Consumer<Database> nodes = db -> db.transaction(() -> {
      for (int i = 0; i < 301; i++)
        db.newVertex("C").set("k1", 7).set("k2", i).save();
    });
    final String query = "UNWIND [7, 7] AS k MATCH (n:C {k1: k}) SET n.k2 = 5 RETURN count(*)";
    assertPathsAgree(db -> {
      fixture(db);
      nodes.accept(db);
    }, query);

    nodes.accept(database);
    // the clause in front keeps the statement on the steps
    for (final String clauseBefore : new String[] { "", LegacySteps.FIRST_CLAUSE }) {
      database.begin();
      try {
        assertThat(run(clauseBefore + query)).as(clauseBefore + query).containsExactly("602");
      } finally {
        database.rollback();
      }
    }
  }

  /**
   * A label disjunction, and an OR over two indexes, read one seek after the other, each of them the entries of a prefix here. Every
   * node moves the entry of its mirror to the front of the prefix, behind a walk that has not reached it yet: each node is still met
   * once, and each one is written.
   */
  @ParameterizedTest
  @CsvSource(delimiter = ';', value = {
      "MATCH (n:C|D {k1: 7}); NodeByLabelDisjunctionIndexSeek; 1400",
      "MATCH (n:C|D) WHERE n.k1 = 7; NodeByLabelDisjunctionIndexSeek; 1400",
      "MATCH (n:C) WHERE n.k1 = 7 OR n.id = -7; NodeIndexUnionSeek; 700" })
  void everySeekOfADisjunctionReadsItsPrefixBeforeTheStatementWritesIt(final String match, final String operator, final int matched) {
    final int mirrored = 700;
    final Consumer<Database> nodes = db -> {
      db.command("sql", "CREATE VERTEX TYPE D");
      db.command("sql", "CREATE PROPERTY D.k1 INTEGER");
      db.command("sql", "CREATE PROPERTY D.k2 INTEGER");
      db.command("sql", "CREATE INDEX ON D (k1, k2) NOTUNIQUE");
      db.command("sql", "CREATE PROPERTY C.id INTEGER");
      db.command("sql", "CREATE INDEX ON C (id) NOTUNIQUE");
      db.transaction(() -> {
        for (final String type : new String[] { "C", "D" }) {
          final MutableVertex[] created = new MutableVertex[mirrored];
          for (int i = 0; i < mirrored; i++)
            created[i] = db.newVertex(type).set("k1", 7).set("k2", i).set("id", i).set("name", type + i).save();
          for (int i = 0; i < mirrored; i++)
            created[i].newEdge("R", created[mirrored - 1 - i]).save();
        }
      });
    };
    nodes.accept(database);
    assertPlan(match, operator);

    final String mirror = " MATCH (n)-[:R]->(m) ";
    final String set = "SET m.k2 = -1 - m.id RETURN n.name";
    final SoftAssertions softly = new SoftAssertions();
    for (final String query : new String[] {
        // planned whole
        match + mirror + set,
        // planned by its segments
        match + " WITH n" + mirror + set, "UNWIND [7] AS k " + match + mirror + set,
        "MATCH (q:Q {id: 1}) WITH q " + match + " WITH q, n" + mirror + set,
        match + " WITH n" + mirror + "REMOVE m.k2 RETURN n.name",
        match + " WITH n" + mirror + "SET m += {k2: -1 - m.id} RETURN n.name" }) {
      // the clause in front keeps the statement on the steps
      for (final String clauseBefore : new String[] { "", LegacySteps.FIRST_CLAUSE }) {
        database.begin();
        try {
          softly.assertThat(run(clauseBefore + query)).as(clauseBefore + query).hasSize(matched).doesNotHaveDuplicates();
          softly.assertThat(run("MATCH (n:C|D) WHERE n.id >= 0 AND (n.k2 < 0 OR n.k2 IS NULL) RETURN count(n)"))
              .as("nodes written by " + clauseBefore + query).containsExactly(String.valueOf(matched));
        } finally {
          database.rollback();
        }
      }
      final Outcome outcome = BothPaths.compareWrites(db -> {
        fixture(db);
        nodes.accept(db);
      }, query, Map.of());
      softly.assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isEqualTo(Verdict.AGREE);
    }
    softly.assertAll();
  }

  /**
   * A DOUBLE of the row equals every decimal that narrows to it, so a whole key is a walk of the keys around it as well: the entry of a
   * node moves ahead of that walk when the statement writes the key.
   */
  @Test
  void aSeekOfTheDecimalsAroundADoubleWhoseIndexTheStatementWrites() {
    final Consumer<Database> decimals = db -> {
      db.command("sql", "CREATE VERTEX TYPE D");
      for (final String property : new String[] { "d", "e" })
        db.command("sql", "CREATE PROPERTY D." + property + " DECIMAL");
      db.command("sql", "CREATE PROPERTY D.k INTEGER");
      db.command("sql", "CREATE INDEX ON D (d) NOTUNIQUE");
      db.command("sql", "CREATE INDEX ON D (e, k) NOTUNIQUE");
      db.transaction(() -> {
        // 0.1 and the decimals around it, all of which narrow to the double 0.1, then one that does not. More than the 256 entries of a
        // range the steps read before they serve the first (#15815)
        for (int i = -150; i <= 150; i++) {
          final BigDecimal around = new BigDecimal("0.1").add(BigDecimal.valueOf(i, 20));
          db.newVertex("D").set("d", around).set("e", around).set("k", i).set("name", "d" + i).save();
        }
        db.newVertex("D").set("d", new BigDecimal("0.2")).set("e", new BigDecimal("0.2")).set("k", 1).set("name", "other").save();
      });
    };
    decimals.accept(database);
    for (final String property : new String[] { "d", "e" }) {
      final String read = "UNWIND [{%s: 0.1}, {%s: 0.3}, {%s: 0.1}] AS r MATCH (n:D {%s: r.%s})".replace("%s", property);
      assertPlan(read, "IndexNestedLoopJoin(n:D)");
      for (final String write : new String[] {
          // the map of the row holds the key looked up, so nothing keeps the write behind the read: each entry moves to 0.1
          "SET n += r, n.hits = coalesce(n.hits, 0) + 1 RETURN n.name, n.hits", "SET n += r RETURN n.name",
          "SET n.k = 1000 - n.k, n.hits = coalesce(n.hits, 0) + 1 RETURN count(*)", "SET n.d = 0.2, n.e = 0.2 RETURN n.name",
          "CREATE (:D {d: 0.1, e: 0.1, k: 7}) RETURN count(*)", "DELETE n RETURN count(*)" })
        assertPathsAgree(decimals, read + " " + write);
    }
  }

  /**
   * A text that spells a record id no id can encode equals no number, read from the row by the pattern or by a WHERE, whose key the
   * steps look up in the index. The other rows are written.
   */
  @Test
  void aRecordIdTextNoIdEncodesAsAKeyOfTheRow() {
    for (final String type : new String[] { "T", "U" })
      for (final String read : new String[] { "MATCH (n:%s {id: k})", "MATCH (n:%s) WHERE n.id = k" }) {
        final String query = "UNWIND ['#99999999:0', 2, '#-1:-1'] AS k " + read.formatted(type) + " SET n.x = 1 RETURN n.name";
        database.transaction(() -> assertThat(run(query)).as(query).containsExactly(type.toLowerCase() + "2"));
        assertPathsAgree(CypherMatchInputRowsWriteTest::fixture, query);
      }
  }

  /** The same as a constant of the pattern, which the optimizer looks up in the index: nothing is written. */
  @Test
  void aRecordIdTextNoIdEncodesAsAConstantKey() {
    for (final String type : new String[] { "T", "U" })
      for (final String constant : new String[] { "'#99999999:0'", "'#-1:-1'" })
        assertPin("UNWIND [1, 2] AS k MATCH (n:%s {id: %s}) SET n.x = 1 RETURN n.name".formatted(type, constant), List.of());
  }

  /**
   * A CALL that only reads runs for every input row ahead of the write behind it, on both paths: none of its rows counts a node the
   * statement creates.
   */
  @Test
  void aReadCallAnswersAsBeforeTheWriteBehindIt() {
    final CypherProcedure probe = new CreatedProbe();
    CypherProcedureRegistry.registerOrReplace(probe);
    try {
      for (final String read : new String[] { "MATCH (n:T {id: k % 4})", "MATCH (n:U {id: k % 4})" }) {
        final String query = "UNWIND range(1, 250) AS k " + read
            + " CALL probe15799.created() YIELD created CREATE (:N {id: k}) RETURN created, count(*)";
        database.transaction(() -> assertThat(run(query)).as(query).containsExactly("0-188"));
        database.transaction(() -> run("MATCH (n:N) DELETE n"));
        assertPathsAgree(CypherMatchInputRowsWriteTest::fixture, query);
      }
    } finally {
      CypherProcedureRegistry.unregister(probe.getName());
    }
  }

  /** The rows a CALL holds ahead of the write behind it count against the same limit on both paths, and nothing else refuses these. */
  @Test
  void theRowsOfAReadCallAheadOfAWriteAreLimited() {
    for (final String read : new String[] { "MATCH (n:T {id: k % 4})", "MATCH (n:U {id: k % 4})" })
      for (final String write : new String[] { "CREATE (:N {id: k, name: label})", "SET n.x = coalesce(n.x, 0) + 1" }) {
        final String query = "UNWIND range(1, 250) AS k " + read + " CALL db.labels() YIELD label " + write;
        assertPathsAgree(CypherMatchInputRowsWriteTest::fixture, query);
        final Outcome limited = BothPaths.compareWrites(db -> {
          fixture(db);
          db.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 100L);
        }, query, Map.of());
        assertThat(limited.verdict()).as("%s: %s", query, limited.detail()).isEqualTo(Verdict.BOTH_FAILED);
        assertThat(limited.detail()).as(query).contains("procedure call rows ahead of a write");
      }
  }

  /** The key a later row writes is taken by an earlier one: both paths refuse the statement for the same key of the same index. */
  @Test
  void aDuplicateKeyIsRefusedAlike() {
    assertRefused("UNWIND range(1, 300) AS k MATCH (n:T {id: k}) SET n.id = 5", "Duplicated key [5]");
  }

  /** The seek of several types reads the whole key alone: a prefix walks the types. */
  @Test
  void aSeekOfSeveralTypesWhoseIndexTheStatementWrites() {
    for (final String read : new String[] { "MATCH (n:C|T {k1: k % 3})", "MATCH (n:C|T {k1: k % 3, k2: 1})", "MATCH (n:T|Q {id: k % 4})",
        "MATCH (n {id: k % 4})", "MATCH (n:T) WHERE n.id IN [k % 4, k % 3 + 1]" })
      for (final String write : new String[] { "SET n.k2 = 1", "SET n.k2 = n.k2 + 10 RETURN k, n.name", "SET n.k1 = n.k1 + 1 RETURN k",
          "SET n.v = coalesce(n.v, 0) + k", "CREATE (:T {k1: k % 3, k2: 1}) RETURN count(*)", "DELETE n RETURN k" })
        assertPathsAgree(CypherMatchInputRowsWriteTest::withoutRelationships, "UNWIND range(1, 250) AS k " + read + " " + write);
  }

  /** A key the index cannot be asked with walks the label for that row, as a row does whose index went stale. */
  @Test
  void aWalkOfTheLabelInPlaceOfASeek() {
    final String read = "UNWIND range(1, 250) AS k MATCH (n:T {id: CASE k % 5 WHEN 0 THEN [1] WHEN 1 THEN true ELSE k % 5 - 1 END})";
    assertPlan(read, "IndexNestedLoopJoin(n:T)");
    for (final String write : new String[] { "SET n.v = n.v + 1", "SET n.id = n.id + 10 RETURN n.name",
        "CREATE (:T {name: 'new'}) RETURN count(*)", "DELETE n RETURN k", "SET n:L RETURN n.name" })
      assertPathsAgree(CypherMatchInputRowsWriteTest::fixture, read + " " + write);
  }

  /** The rows a join buffered hold the nodes as they were before the clauses behind it wrote them for the rows before. */
  @Test
  void bufferedRecordsChangedByASet() {
    for (final String read : new String[] { "UNWIND range(1, 250) AS k MATCH (n:U {id: k % 4}), (m:U {id: (k + 1) % 4})",
        "UNWIND range(1, 50) AS k MATCH (n:U {id: k % 4}), (m:U)", "UNWIND range(1, 250) AS k MATCH (n:T {id: k % 4}), (m:U {id: k % 3})" })
      for (final String write : new String[] { "SET n.v = coalesce(n.v, 0) + k", "SET m.v = coalesce(m.v, 0) + k RETURN k, n.v, m.v",
          "CREATE (:N {id: n.id}) SET n.v = coalesce(n.v, 0) + 1", "CREATE (n)-[:S]->(:N) SET n.v = COUNT { (n)-[:S]->() }" })
        assertPathsAgree(CypherMatchInputRowsWriteTest::fixture, read + " " + write);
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
    assertPathsAgree(manyNodes, "UNWIND [1, 2] AS k MATCH (n:U) CREATE (n)-[:S {n: k}]->(:N {id: n.id})");
    assertPathsAgree(manyNodes, "UNWIND [1, 2] AS k MATCH (n:U) SET n.v = coalesce(n.v, 0) + k");
  }

  /**
   * An analytical view holds the nodes as they were when it was built, and the statement writes them: it answers with the view what the
   * steps answer without one.
   */
  @Test
  void aStatementThatWritesAnswersWithAnAnalyticalViewAsWithoutOne() {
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
      final Outcome outcome = BothPaths.compareWrites(withView, CypherMatchInputRowsWriteTest::chain, query, Map.of());
      softly.assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isEqualTo(Verdict.AGREE);
    }
    softly.assertAll();
  }

  /** A relationship that is named and never read again is not loaded, as on the steps, although a clause writes behind it. */
  @Test
  void aRelationshipNoClauseReadsIsNotLoaded() {
    final String read = "UNWIND [1, 2] AS k MATCH (a:A {id: k})-[r:R]->(b) ";
    assertThat(explain(database, read + "SET b.x = k RETURN b.name")).contains("ExpandAll(a)-[:R]->(b)");
    assertThat(explain(database, read + "SET b.x = r.n RETURN b.name")).contains("ExpandAll(a)-[r:R]->(b)");
    assertPathsAgree(CypherMatchInputRowsWriteTest::fixture, read + "SET b.x = k RETURN b.name");
  }

  /** A DELETE behind a WITH that hands its rows on one at a time waits for the rows after it, whichever path reads them (#15960). */
  @Test
  void aNodeDeletedBehindAWith() {
    final SoftAssertions softly = new SoftAssertions();
    for (final String read : new String[] { "MATCH (n:T {id: k % 4})", "MATCH (n:U {id: k % 4})", "MATCH (n:U) WHERE n.id = k % 4",
        "MATCH (m:U {id: k % 4}) MATCH (n:T {id: m.id})" })
      for (final String write : new String[] { "WITH n, k DELETE n RETURN count(*)", "WITH n AS m, k DETACH DELETE m RETURN k",
          "WITH n, k DELETE n CREATE (:N {id: k})", "WITH n, k UNWIND [1] AS x DELETE n RETURN count(*)",
          "WITH DISTINCT n, k WHERE k > 3 DELETE n RETURN k", "WITH n, k LIMIT 1000 DELETE n RETURN k", "WITH n, k DELETE n RETURN k LIMIT 5",
          "WITH n, k MATCH (q:Q {id: 7}) DELETE n RETURN k, q.name", "WITH n, k DELETE n MERGE (:N {id: k % 10}) RETURN k",
          "WITH n, k SET n.v = k DELETE n RETURN k", "WITH n, k DELETE n WITH k MATCH (t:Q) RETURN k, t.name",
          "WITH n, k DELETE n RETURN k, COUNT { MATCH (:U) } AS left" })
        assertDeleteBehindAWith(softly, CypherMatchInputRowsWriteTest::withoutRelationships,
            "UNWIND range(1, 250) AS k " + read + " " + write);
    softly.assertAll();

    // a row reads the node it deleted, and a node that keeps a relationship is refused
    assertVerdict(Verdict.BOTH_FAILED, CypherMatchInputRowsWriteTest::withoutRelationships,
        "UNWIND range(1, 250) AS k MATCH (n:T {id: k % 4}) WITH n, k DELETE n RETURN n.name");
    assertVerdict(Verdict.BOTH_FAILED, CypherMatchInputRowsWriteTest::fixture,
        "UNWIND range(1, 250) AS k MATCH (n:A {id: k % 4}) WITH n, k DELETE n RETURN k");
  }

  /** As {@link #aNodeDeletedBehindAWith}, for a relationship a later row expands again, and for the nodes at its ends. */
  @Test
  void aRelationshipDeletedBehindAWith() {
    final SoftAssertions softly = new SoftAssertions();
    for (final String read : new String[] {
        "UNWIND range(1, 250) AS k MATCH (n:A {id: 10 + k % 7})-[r:R]->(m)",
        "UNWIND range(1, 250) AS k MATCH (n:A {id: 10 + k % 7})-[r:R]-(m)",
        "UNWIND range(1, 250) AS k MATCH (n:A {id: 10 + k % 7})-[r:R]->(m)-[:S]->(o)",
        "UNWIND range(1, 250) AS k MATCH (n:A {id: 10 + k % 7}) MATCH (n)-[r:R]->(m)",
        "MATCH (n:A) WITH n, n.id AS k MATCH (n)-[r]-(m)",
        "MATCH (n:A)-[r:R]->(m)-[:R]->(o) WITH n, r, m, n.id AS k",
        "MATCH (n:A)-[r:R]-(m) WITH n, r, m, n.id AS k" })
      for (final String write : new String[] { "WITH r, k DELETE r RETURN k", "WITH r AS q, k DETACH DELETE q",
          "WITH n, m, k DETACH DELETE n, m RETURN k", "WITH n, r, k DELETE r SET n.v = coalesce(n.v, 0) + k RETURN k",
          "WITH n, r, k DELETE r CREATE (n)-[:S {n: k}]->(:N {id: k})", "WITH r, k MATCH (t:T {id: 2}) DELETE r RETURN k, t.name",
          "WITH r, k DELETE r RETURN k LIMIT 5" })
        assertDeleteBehindAWith(softly, CypherMatchInputRowsWriteTest::chain, read + " " + write);
    // a relationship from a node to itself, and two between the same nodes
    for (final String write : new String[] { "WITH r, k DELETE r RETURN k", "WITH n, k DETACH DELETE n RETURN k" })
      for (final String pattern : new String[] { "(n:A {id: 1 + k % 3})-[r:S]-(m)", "(n:A {id: 1 + k % 3})-[r:S]->(n)" })
        assertDeleteBehindAWith(softly, CypherMatchInputRowsWriteTest::loops, "UNWIND range(1, 250) AS k MATCH " + pattern + " " + write);
    softly.assertAll();
  }

  /**
   * The end of a relationship an earlier row deleted, for a relationship between two nodes the pattern has bound already: read off the
   * relationship, which the row holds as the MATCH read it (#15960).
   */
  @Test
  void theEndOfARelationshipDeletedForAnEarlierRow() {
    final SoftAssertions softly = new SoftAssertions();
    for (final String read : new String[] { "MATCH (n:A {id: 1 + k % 3})-[r:S]->(n)", "MATCH (n:A) MATCH (n)-[r:S]->(n) WHERE n.id = 1 + k % 3",
        "MATCH (n:A {id: 1})-[:S]->(m:A {id: 2}) MATCH (n)-[r:S]-(m)", "MATCH (n:A)-[:R]->(m), (n)-[:R]->(o), (m)-[r:R]->(o)" })
      for (final String write : new String[] { "WITH r, k DETACH DELETE endNode(r) RETURN k", "WITH r, k DETACH DELETE startNode(r) RETURN k",
          "WITH r, k DETACH DELETE r, endNode(r) RETURN k", "DETACH DELETE endNode(r) RETURN k", "DETACH DELETE startNode(r) RETURN k" })
        assertDeleteBehindAWith(softly, CypherMatchInputRowsWriteTest::loops, "UNWIND range(1, 250) AS k " + read + " " + write);
    softly.assertAll();
  }

  /** The counts of a DELETE behind a WITH: each node and relationship once, however many rows hold it. */
  @Test
  void aDeleteBehindAWithCountsOnce() {
    final String nodes = "UNWIND range(1, 250) AS k MATCH (n:T {id: k % 4}) WITH n, k DELETE n RETURN k";
    assertThat(counts(database, nodes)).contains("\"nodesDeleted\":3").isEqualTo(counts(database, ON_THE_STEPS + nodes));
    final String relationships = "UNWIND range(1, 250) AS k MATCH (:A {id: k % 4})-[r:R]-() WITH r, k DELETE r RETURN k";
    assertThat(counts(database, relationships)).contains("\"relationshipsDeleted\":3")
        .isEqualTo(counts(database, ON_THE_STEPS + relationships));
  }

  /** What a body writes for a row is met by the rows the steps read after it: such a statement keeps its steps. */
  @Test
  void aWriteInABodyKeepsTheSteps() {
    for (final String write : new String[] { "FOREACH (x IN [n] | DETACH DELETE x) RETURN k", "CALL (n) { DETACH DELETE n } RETURN k",
        "SET n.x = own.body(k)" })
      assertThat(BothPaths.compareWrites(CypherMatchInputRowsWriteTest::fixture,
          "UNWIND range(1, 250) AS k MATCH (n:U {id: k % 4}) " + write, Map.of()).verdict()).as(write).isEqualTo(Verdict.NOT_OPTIMIZED);
  }

  /**
   * The rows of a statement and what it changes in the graph, then the comparison of the two paths, each on a graph of its own: the
   * optimizer plans the statement, and answers as the steps.
   *
   * @param changes a line with a minus for each node or relationship as it was, with a plus as it is now
   */
  private void assertPin(final String query, final List<String> rows, final String... changes) {
    final List<String> before = graph();
    database.transaction(() -> assertThat(run(query)).as(query).containsExactlyInAnyOrderElementsOf(rows));
    assertThat(changes(before, graph())).as(query).containsExactlyInAnyOrder(changes);
    assertPathsAgree(CypherMatchInputRowsWriteTest::fixture, query);
  }

  /** A statement that fails with the message given, and leaves the graph as it was. */
  private void assertRefused(final String query, final String message) {
    final List<String> before = graph();
    assertThatThrownBy(() -> database.transaction(() -> run(query))).as(query).hasStackTraceContaining(message);
    assertThat(changes(before, graph())).as(query).isEmpty();
    assertVerdict(Verdict.BOTH_FAILED, CypherMatchInputRowsWriteTest::fixture, query);
  }

  /** The statement returns on the optimizer the rows of the steps, and leaves the same graph. */
  private static void assertPathsAgree(final Consumer<Database> fixture, final String query) {
    assertVerdict(Verdict.AGREE, fixture, query);
  }

  private static void assertVerdict(final Verdict verdict, final Consumer<Database> fixture, final String query) {
    final Outcome outcome = BothPaths.compareWrites(fixture, query, Map.of());
    assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isEqualTo(verdict);
  }

  /** The optimizer plans the statement, returns the rows of the steps, as many of them under a LIMIT, and leaves the same graph. */
  private static void assertDeleteBehindAWith(final SoftAssertions softly, final Consumer<Database> fixture, final String query) {
    final Outcome outcome = BothPaths.compareWrites(fixture, query, Map.of());
    softly.assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isIn(Verdict.AGREE, Verdict.COUNT_ONLY);
  }

  /** The counts a statement reports, which is then taken back. */
  private static String counts(final Database database, final String query) {
    database.begin();
    try (final ResultSet rs = database.command("opencypher", query)) {
      while (rs.hasNext())
        rs.next();
      return rs.getStatistics().orElseThrow().toJSON().toString();
    } finally {
      database.rollback();
    }
  }

  /** The plan of a pattern, read from a statement that only returns it. */
  private void assertPlan(final String read, final String... operators) {
    assertThat(explain(database, read + " RETURN n")).as(read).contains(operators);
  }

  private static String explain(final Database database, final String query) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  /** What a user gets for a statement, its rows or its refusal, then the graph it left, all of which is taken back. */
  private static List<String> answer(final Database database, final SecurityDatabaseUser user, final String query) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContext(database.getDatabasePath());
    context.setCurrentUser(user);
    final List<String> answer = new ArrayList<>();
    database.begin();
    try {
      try {
        final List<String> rows = run(database, query);
        Collections.sort(rows);
        answer.add("rows " + rows);
      } catch (final SecurityException e) {
        answer.add("refused " + e.getMessage());
      }
      context.setCurrentUser(null);
      final List<String> graph = graph(database);
      Collections.sort(graph);
      answer.addAll(graph);
    } finally {
      database.rollback();
    }
    return answer;
  }

  private static List<String> rows(final String... rows) {
    return List.of(rows);
  }

  /** Runs a statement and returns its rows, each one as its values joined by a dash, in the order of its columns, a node as its line. */
  private List<String> run(final String query) {
    return run(database, query);
  }

  private List<String> run(final String query, final Map<String, Object> parameters) {
    return run(database, query, parameters);
  }

  private static List<String> run(final Database database, final String query) {
    return run(database, query, Map.of());
  }

  private static List<String> run(final Database database, final String query, final Map<String, Object> parameters) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", query, parameters)) {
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
    return graph(database);
  }

  private static List<String> graph(final Database database) {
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

  /** The fixture with an S from each node of A to itself, and two more from a1 to a2. */
  private static void loops(final Database database) {
    fixture(database);
    database.transaction(() -> {
      run(database, "MATCH (a:A) CREATE (a)-[:S {n: a.id}]->(a)");
      run(database, "MATCH (a:A {id: 1}), (b:A {id: 2}) CREATE (a)-[:S {n: 11}]->(b), (a)-[:S {n: 12}]->(b)");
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

  /** Answers one row, the number of {@code N} nodes at the time of the call. */
  private static final class CreatedProbe implements CypherProcedure {
    @Override
    public String getName() {
      return "probe15799.created";
    }

    @Override
    public int getMinArgs() {
      return 0;
    }

    @Override
    public int getMaxArgs() {
      return 0;
    }

    @Override
    public String getDescription() {
      return "Returns the number of N nodes";
    }

    @Override
    public List<String> getYieldFields() {
      return List.of("created");
    }

    @Override
    public Stream<Result> execute(final Object[] args, final Result input, final CommandContext context) {
      return Stream.of(new ResultInternal().setProperty("created", context.getDatabase().countType("N", false)));
    }
  }
}
