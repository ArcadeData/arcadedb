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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.engine.MergedEdgeRegistry;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for relationship MERGE: parallel edges found through an index, relationship uniqueness inside one pattern,
 * the index lookup of a relationship key and its ACL, the {@code merge.relationship} procedure, undirected self-loops and
 * concurrent merges of the same relationship.
 * <p>
 * Each nested class holds the regression tests of one GitHub issue, named in its Javadoc.
 */
class CypherMergeRelationshipRegressionTest {
  /**
   * Regression tests for #13137: a relationship MERGE with one end bound and the other an unbound node pattern found through an
   * index answered ONE relationship between the two nodes, where the same pattern without the index, and Neo4j 5.26, answer one row per
   * relationship: a RETURN had too few rows and an ON MATCH SET or a SET after the MERGE reached only the first of them. Type {@code E}
   * has an index on {@code k}, type {@code F} has none and is the control: both must answer alike.
   */
  @Nested
  class MergeIndexSeekParallelEdges extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.command("sql", "CREATE VERTEX TYPE E");
        database.command("sql", "CREATE PROPERTY E.k STRING");
        database.command("sql", "CREATE INDEX ON E (k) NOTUNIQUE");
        database.command("sql", "CREATE VERTEX TYPE F");
        for (final String t : new String[] { "E", "F" }) {
          database.command("opencypher", "CREATE (:" + t + " {k: 'ka'}), (:" + t + " {k: 'kb'}), (:" + t + " {k: 'kc'})");
          // a -> b twice, b -> a once, a self-loop pair on c
          database.command("opencypher", "MATCH (a:" + t + " {k: 'ka'}), (b:" + t + " {k: 'kb'}) CREATE (a)-[:R" + t + " {i: 1}]->(b), (a)-[:R" + t
              + " {i: 2}]->(b), (b)-[:R" + t + " {i: 3}]->(a)");
          database.command("opencypher", "MATCH (c:" + t + " {k: 'kc'}) CREATE (c)-[:R" + t + " {i: 4}]->(c), (c)-[:R" + t + " {i: 5}]->(c)");
        }
      });
    }

    // Regression: #13137
    @Test
    void aBoundLeftEndAnswersEveryParallelRelationship() {
      for (final String t : new String[] { "F", "E" })
        assertThat(ints("MATCH (a:" + t + " {k: 'ka'}) MERGE (a)-[r:R" + t + "]->(b:" + t + " {k: 'kb'}) RETURN r.i AS v")).as(t).containsExactlyInAnyOrder(1L, 2L);
    }

    // Regression: #13137
    @Test
    void aBoundRightEndAnswersEveryParallelRelationship() {
      for (final String t : new String[] { "F", "E" }) {
        assertThat(ints("MATCH (b:" + t + " {k: 'kb'}) MERGE (a:" + t + " {k: 'ka'})-[r:R" + t + "]->(b) RETURN r.i AS v")).as(t).containsExactlyInAnyOrder(1L, 2L);
        assertThat(ints("MATCH (b:" + t + " {k: 'kb'}) MERGE (a:" + t + " {k: 'ka'})<-[r:R" + t + "]-(b) RETURN r.i AS v")).as(t).containsExactlyInAnyOrder(3L);
      }
    }

    // Regression: #13137
    @Test
    void anUndirectedPatternAnswersTheRelationshipsOfBothDirections() {
      for (final String t : new String[] { "F", "E" })
        assertThat(ints("MATCH (a:" + t + " {k: 'ka'}) MERGE (a)-[r:R" + t + "]-(b:" + t + " {k: 'kb'}) RETURN r.i AS v")).as(t).containsExactlyInAnyOrder(1L, 2L, 3L);
    }

    // Regression: #13137
    @Test
    void aSelfLoopIsOneMatchWhateverTheDirection() {
      for (final String t : new String[] { "F", "E" })
        assertThat(ints("MATCH (c:" + t + " {k: 'kc'}) MERGE (c)-[r:R" + t + "]->(d:" + t + " {k: 'kc'}) RETURN r.i AS v")).as(t).containsExactlyInAnyOrder(4L, 5L);
      // the undirected pattern meets a self-loop from both sides: one match each. Only the indexed end is asserted: the walk of an
      // unindexed end answers a self-loop twice until #13122 (issue #13117) is merged
      assertThat(ints("MATCH (c:E {k: 'kc'}) MERGE (c)-[r:RE]-(d:E {k: 'kc'}) RETURN r.i AS v")).containsExactlyInAnyOrder(4L, 5L);
    }

    // Regression: #13137
    @Test
    void aRelationshipPropertyKeepsTheMatchingOnesOnly() {
      for (final String t : new String[] { "F", "E" }) {
        assertThat(ints("MATCH (a:" + t + " {k: 'ka'}) MERGE (a)-[r:R" + t + " {i: 2}]->(b:" + t + " {k: 'kb'}) RETURN r.i AS v")).as(t).containsExactly(2L);
        assertThat(count("MATCH ()-[r:R" + t + "]->() RETURN count(r) AS v")).as(t).isEqualTo(5L);
      }
    }

    // Regression: #13137
    @Test
    void onMatchSetAndSetReachEveryParallelRelationship() {
      for (final String t : new String[] { "F", "E" }) {
        final List<Long> rows = ints("MATCH (a:" + t + " {k: 'ka'}) MERGE (a)-[r:R" + t + "]->(b:" + t + " {k: 'kb'}) ON MATCH SET r.m = 1 RETURN r.i AS v");
        assertThat(rows).as(t).containsExactlyInAnyOrder(1L, 2L);
        assertThat(ints("MATCH ()-[r:R" + t + "]->() WHERE r.m = 1 RETURN r.i AS v")).as(t).containsExactlyInAnyOrder(1L, 2L);

        ints("MATCH (a:" + t + " {k: 'ka'}) MERGE (a)-[r:R" + t + "]->(b:" + t + " {k: 'kb'}) SET r.s = 2 RETURN r.i AS v");
        assertThat(ints("MATCH ()-[r:R" + t + "]->() WHERE r.s = 2 RETURN r.i AS v")).as(t).containsExactlyInAnyOrder(1L, 2L);
      }
    }

    // Regression: #13137
    @Test
    void anEndSharedByTheParallelMatchesSeesTheWriteOfThePreviousOne() {
      database.transaction(() -> {
        database.command("opencypher", "MATCH (b:E {k: 'kb'}) SET b.hits = 0");
        database.command("opencypher", "MATCH (b:F {k: 'kb'}) SET b.hits = 0");
      });
      for (final String t : new String[] { "F", "E" }) {
        ints("MATCH (a:" + t + " {k: 'ka'}) MERGE (a)-[r:R" + t + "]->(b:" + t + " {k: 'kb'}) ON MATCH SET b.hits = b.hits + 1 RETURN r.i AS v");
        assertThat(ints("MATCH (b:" + t + " {k: 'kb'}) RETURN b.hits AS v")).as(t).containsExactly(2L);
      }
    }

    // Regression: #13137
    @Test
    void aPathVariableIsBoundOncePerRelationship() {
      for (final String t : new String[] { "F", "E" })
        assertThat(ints("MATCH (a:" + t + " {k: 'ka'}) MERGE p = (a)-[r:R" + t + "]->(b:" + t + " {k: 'kb'}) RETURN length(p) AS v")).as(t).containsExactly(1L, 1L);
    }

    // Regression: #13137
    @Test
    void aMissingRelationshipIsCreatedOnceAndFoundAgain() {
      for (final String t : new String[] { "F", "E" }) {
        for (int i = 0; i < 2; i++)
          assertThat(ints("MATCH (a:" + t + " {k: 'ka'}) MERGE (a)-[r:R" + t + " {i: 9}]->(b:" + t + " {k: 'kb'}) RETURN r.i AS v")).as(t).containsExactly(9L);
        assertThat(count("MATCH ()-[r:R" + t + "]->() RETURN count(r) AS v")).as(t).isEqualTo(6L);
      }
    }

    private long count(final String query) {
      return ints(query).getFirst();
    }

    private List<Long> ints(final String query) {
      final List<Long> values = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query)) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            values.add(((Number) row.getProperty("v")).longValue());
          }
        }
      });
      return values;
    }
  }

  /**
   * Regression tests for #14096: a MERGE whose pattern has several relationships matched ONE relationship for two of them. Cypher binds
   * a relationship once per pattern, MATCH honours it, and so does Neo4j 5.26 for MERGE: a path that needs two distinct edges is not
   * found through one, MERGE creates it, and a row is one assignment of distinct relationships. The answers of the first eight tests
   * were taken from Neo4j 5.26.34. The others apply the same rule to a third hop, to lightweight edges and to relationships of different
   * types or of a sub type: they were not run against Neo4j, which has no edge type hierarchy.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class MergePatternRelationshipUniqueness extends TestHelper {

    private void run(final String cypher) {
      database.transaction(() -> database.command("opencypher", cypher).close());
    }

    private List<String> rows(final String cypher, final String... columns) {
      final List<String> out = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", cypher)) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            final StringBuilder sb = new StringBuilder();
            for (final String column : columns)
              sb.append(sb.isEmpty() ? "" : ",").append((Object) row.getProperty(column));
            out.add(sb.toString());
          }
        }
      });
      return out;
    }

    private long count(final String cypher) {
      final long[] value = new long[1];
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", cypher)) {
          value[0] = ((Number) rs.next().getProperty("v")).longValue();
        }
      });
      return value[0];
    }

    private long relationships() {
      return count("MATCH ()-[r:T]->() RETURN count(r) AS v");
    }

    // Regression: #14096
    @Test
    void parallelRelationshipsAnswerOnlyAssignmentsOfDistinctOnes() {
      run("CREATE (a:X {id: 1})-[:T {i: 1}]->(b:Y {id: 2}), (a)-[:T {i: 2}]->(b)");
      assertThat(rows("MATCH (a:X), (b:Y) MERGE (a)-[r0:T]->(b)<-[r1:T]-(a) RETURN r0.i AS i, r1.i AS j", "i", "j"))
          .containsExactlyInAnyOrder("1,2", "2,1");
      assertThat(relationships()).isEqualTo(2L);
    }

    // Regression: #14096
    @Test
    void anUndirectedCycleOfTwoRelationshipsAnswersEachOrderOnce() {
      run("CREATE (x:X {id: 1})-[:T]->(y:Y {id: 2}), (y)-[:T]->(x)");
      assertThat(rows("MATCH (x:X), (y:Y) MERGE (x)-[:T]-(y)-[:T]-(x) RETURN count(*) AS c", "c")).containsExactly("2");
      assertThat(relationships()).isEqualTo(2L);
    }

    // Regression: #14096
    @Test
    void aCycleOfDistinctRelationshipsStillMatches() {
      run("CREATE (x:X {id: 1})-[:T]->(y:Y {id: 2}), (y)-[:T]->(x)");
      assertThat(rows("MATCH (x:X), (y:Y) MERGE (x)-[:T]->(y)-[:T]->(x) RETURN count(*) AS c", "c")).containsExactly("1");
      assertThat(relationships()).isEqualTo(2L);
    }

    // Regression: #14096
    @Test
    void oneRelationshipIsNotBothHopsSoThePatternIsCreated() {
      run("CREATE (x:X {id: 1})-[:T {i: 1}]->(y:Y {id: 2})");
      assertThat(rows("MATCH (x:X), (y:Y) MERGE (x)-[r0:T]-(y)-[r1:T]-(x) RETURN count(*) AS c", "c")).containsExactly("1");
      assertThat(relationships()).isEqualTo(3L);
    }

    // Regression: #14096
    @Test
    void oneSelfLoopIsNotBothHopsSoThePatternIsCreated() {
      run("CREATE (a:X {id: 1})-[:T]->(a)");
      assertThat(rows("MATCH (a:X) MERGE (a)-[:T]->(a)-[:T]->(a) RETURN count(*) AS c", "c")).containsExactly("1");
      assertThat(relationships()).isEqualTo(3L);
    }

    // Regression: #14096
    @Test
    void aBoundMiddleNodeWithOneRelationshipCreatesTheTwoOtherEnds() {
      run("CREATE (x:X {id: 1})-[:T]->(y:Y {id: 2})");
      assertThat(rows("MATCH (b:Y) MERGE (a:X)-[r0:T]-(b)-[r1:T]-(c:X) RETURN count(*) AS c", "c")).containsExactly("1");
      assertThat(count("MATCH (n:X) RETURN count(n) AS v")).isEqualTo(3L);
    }

    // Regression: #14096
    @Test
    void aBoundLastNodeWithOneRelationshipCreatesTheFirstEnd() {
      run("CREATE (x:X {id: 1})-[:T]->(y:Y {id: 2})");
      assertThat(rows("MATCH (c:X) MERGE (a:X)-[r0:T]-(b:Y)-[r1:T]-(c) RETURN count(*) AS c", "c")).containsExactly("1");
      assertThat(count("MATCH (n:X) RETURN count(n) AS v")).isEqualTo(2L);
    }

    // Regression: #14096
    @Test
    void aNamedPathOverOneRelationshipUsedTwiceIsCreated() {
      run("CREATE (x:X {id: 1})-[:T {i: 1}]->(y:Y {id: 2})");
      assertThat(rows("MERGE p = (x:X)-[r0:T]-(y:Y)-[r1:T]-(x) RETURN length(p) AS len", "len")).containsExactly("2");
      assertThat(relationships()).isEqualTo(3L);
    }

    // Regression: #14096
    @Test
    void aRelationshipTakenByTheFirstHopIsNotTakenByTheThirdEither() {
      // the third hop is not next to the first one in the pattern, but it is the same pattern: two edges cannot make three hops
      run("CREATE (x:X {id: 1})-[:T]->(y:Y {id: 2}), (y)-[:T]->(x)");
      assertThat(rows("MATCH (x:X), (y:Y) MERGE (x)-[:T]-(y)-[:T]-(x)-[:T]-(y) RETURN count(*) AS c", "c")).containsExactly("1");
      assertThat(relationships()).isEqualTo(5L);
    }

    // Regression: #14096
    @Test
    void parallelLightweightRelationshipsAreTwoRelationshipsNotOne() {
      // lightweight twins share their identity triple, and a pattern that needs two relationships between the nodes has two to take
      database.command("sql", "CREATE EDGE TYPE L LIGHTWEIGHT");
      run("CREATE (a:X {id: 1})-[:L]->(b:Y {id: 2}), (a)-[:L]->(b)");
      assertThat(rows("MATCH (a:X), (b:Y) MERGE (a)-[:L]->(b)<-[:L]-(a) RETURN count(*) AS c", "c")).containsExactly("2");
      assertThat(count("MATCH (:X)-[r:L]->(:Y) RETURN count(r) AS v")).isEqualTo(2L);
    }

    // Regression: #14096
    @Test
    void oneLightweightRelationshipIsNotBothHopsSoThePatternIsCreated() {
      database.command("sql", "CREATE EDGE TYPE L LIGHTWEIGHT");
      run("CREATE (a:X {id: 1})-[:L]->(b:Y {id: 2})");
      assertThat(rows("MATCH (a:X), (b:Y) MERGE (a)-[:L]->(b)<-[:L]-(a) RETURN count(*) AS c", "c")).containsExactly("1");
      assertThat(count("MATCH (:X)-[r:L]->(:Y) RETURN count(r) AS v")).isEqualTo(3L);
    }

    // Regression: #14096
    @Test
    void relationshipsOfDifferentTypesAreNeverTheSameRelationship() {
      run("CREATE (a:X {id: 1})-[:T]->(b:Y {id: 2}), (a)-[:U]->(b)");
      assertThat(rows("MATCH (a:X), (b:Y) MERGE (a)-[:T]->(b)<-[:U]-(a) RETURN count(*) AS c", "c")).containsExactly("1");
      assertThat(relationships()).isEqualTo(1L);
      assertThat(count("MATCH ()-[r:U]->() RETURN count(r) AS v")).isEqualTo(1L);
    }

    // Regression: #14096
    @Test
    void aRelationshipOfASubTypeIsOneRelationshipWhicheverTypeNamesIt() {
      // an edge answers to its own type and to the types above it, and it is still one edge: the child hop and the parent hop cannot both
      // take it, so the pattern is created, as MATCH answers no row for it
      database.command("sql", "CREATE EDGE TYPE P");
      database.command("sql", "CREATE EDGE TYPE C EXTENDS P");
      run("CREATE (a:X {id: 1})-[:C]->(b:Y {id: 2})");
      assertThat(rows("MATCH (a:X), (b:Y) MATCH (a)-[r0:P]->(b)<-[r1:C]-(a) RETURN count(*) AS c", "c")).containsExactly("0");
      assertThat(rows("MATCH (a:X), (b:Y) MERGE (a)-[:P]->(b)<-[:C]-(a) RETURN count(*) AS c", "c")).containsExactly("1");
      assertThat(count("MATCH (:X)-[r:P]->(:Y) RETURN count(r) AS v")).isEqualTo(3L);
    }
  }

  /**
   * Issue #12483: a MERGE of a relationship between two bound nodes answers its existence check from an exact-key index of the
   * relationship's type, instead of walking an edge list. The walk recorded a read of the head of the list, and any relationship a
   * concurrent transaction gave either node moved it and refused the MERGE at commit: a bulk load of relationships with unique keys
   * between shared vertices was refused about twice per committed batch. The same relationship created concurrently, by any
   * statement and with the key it is committed with, still refuses it through the registry of #11482.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class MergeRelationshipByIndex extends TestHelper {
    private static final String MERGE = "MATCH (a:V {id: 1}), (b:V {id: 2}) MERGE (a)-[e:E {uuid: 'x'}]->(b) SET e.f = 1";
    private static final String BATCH = "UNWIND $rows AS r MATCH (a:V {id: r[0]}), (b:V {id: r[1]}) MERGE (a)-[e:E {uuid: r[2]}]->(b)";

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("V", 1).createProperty("id", Type.INTEGER);
        database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "V", "id");
        database.getSchema().createEdgeType("E", 1).createProperty("uuid", Type.STRING);
        database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "E", "uuid");
        for (int i = 0; i < 6; i++)
          database.newVertex("V").set("id", i).save();
      });
    }

    // Regression: #12483
    /**
     * The shape of the load in the issue: a batch gives a vertex its first relationship in one row and MERGEs another one of it in a
     * later row, whose existence check walked the list the batch had just started; a concurrent batch giving the same vertex its first
     * relationship moved that head, and the walk's head read refused the batch at commit.
     */
    @Test
    void aRelationshipAConcurrentTransactionGaveAnEndpointDoesNotRefuseTheBatch() throws Exception {
      database.begin();
      database.command("opencypher", BATCH, Map.of("rows", List.of(List.of(1, 2, "x1"), List.of(1, 3, "x2"), List.of(4, 2, "x3")))).close();
      // the first relationship of node 1 to another node, and of another node to node 2: both heads the batch walked move
      commitFromAnotherThread("MATCH (a:V {id: 1}), (c:V {id: 5}) CREATE (a)-[:E {uuid: 'y'}]->(c)");
      commitFromAnotherThread("MATCH (c:V {id: 5}), (b:V {id: 2}) CREATE (c)-[:E {uuid: 'z'}]->(b)");
      database.commit();

      assertThat(count("MATCH (a:V {id: 1})-[e:E]->() RETURN count(e) AS c")).isEqualTo(3L);
      assertThat(count("MATCH ()-[e:E]->(b:V {id: 2}) RETURN count(e) AS c")).isEqualTo(3L);
      assertThat(count("MATCH ()-[e:E]->() RETURN count(e) AS c")).isEqualTo(5L);
    }

    // Regression: #12483
    @Test
    void anotherRelationshipCreatedConcurrentlyBetweenTheSameNodesDoesNotRefuseTheBatch() throws Exception {
      database.begin();
      database.command("opencypher", BATCH, Map.of("rows", List.of(List.of(1, 2, "x1"), List.of(1, 2, "x2")))).close();
      // the same two nodes and type, another key: a relationship the MERGE was not looking for
      commitFromAnotherThread("MATCH (a:V {id: 1}), (b:V {id: 2}) CREATE (a)-[:E {uuid: 'y'}]->(b)");
      database.commit();
      assertThat(count("MATCH (a:V {id: 1})-[e:E]->(b:V {id: 2}) RETURN count(e) AS c")).isEqualTo(3L);
    }

    // Regression: #12483
    @Test
    void theSameRelationshipCreatedConcurrentlyRefusesTheMerge() throws Exception {
      database.begin();
      database.command("opencypher", MERGE).close();
      commitFromAnotherThread("MATCH (a:V {id: 1}), (b:V {id: 2}) CREATE (a)-[:E {uuid: 'x'}]->(b)");
      assertThatThrownBy(() -> database.commit()).isInstanceOf(ConcurrentModificationException.class);

      // the retry finds it and does not create it again
      database.transaction(() -> database.command("opencypher", MERGE).close());
      assertThat(count("MATCH (a:V {id: 1})-[e:E {uuid: 'x'}]->(b:V {id: 2}) RETURN count(e) AS c")).isEqualTo(1L);
      assertThat(count("MATCH (a:V {id: 1})-[e:E {uuid: 'x'}]->(b:V {id: 2}) RETURN e.f AS c")).isEqualTo(1L);
    }

    // Regression: #12483
    /** The key is the one the relationship is committed with: a SET after the CREATE gives it, and it is the one marked. */
    @Test
    void theSameRelationshipGivenItsKeyByASetAfterItsCreationRefusesTheMerge() throws Exception {
      database.begin();
      database.command("opencypher", MERGE).close();
      commitFromAnotherThread("MATCH (a:V {id: 1}), (b:V {id: 2}) CREATE (a)-[e:E]->(b) SET e.uuid = 'x'");
      assertThatThrownBy(() -> database.commit()).isInstanceOf(ConcurrentModificationException.class);
    }

    // Regression: #12483
    /** The same relationship created the other way round: an undirected MERGE would have found it, the key is the unordered pair. */
    @Test
    void theSameRelationshipCreatedConcurrentlyTheOtherWayRoundRefusesAnUndirectedMerge() throws Exception {
      database.begin();
      database.command("opencypher", "MATCH (a:V {id: 1}), (b:V {id: 2}) MERGE (a)-[e:E {uuid: 'x'}]-(b)").close();
      commitFromAnotherThread("MATCH (a:V {id: 1}), (b:V {id: 2}) CREATE (b)-[:E {uuid: 'x'}]->(a)");
      assertThatThrownBy(() -> database.commit()).isInstanceOf(ConcurrentModificationException.class);
    }

    // Regression: #12483
    @Test
    void theSameRelationshipMergedConcurrentlyRefusesTheMerge() throws Exception {
      database.begin();
      database.command("opencypher", MERGE).close();
      commitFromAnotherThread(MERGE);
      assertThatThrownBy(() -> database.commit()).isInstanceOf(ConcurrentModificationException.class);
      assertThat(count("MATCH (a:V {id: 1})-[e:E {uuid: 'x'}]->(b:V {id: 2}) RETURN count(e) AS c")).isEqualTo(1L);
    }

    // Regression: #12483
    /** A relationship of a subtype is found by a MERGE of its super type, and created concurrently it refuses one. */
    @Test
    void aRelationshipOfASubtypeCreatedConcurrentlyRefusesTheMergeOfItsSuperType() throws Exception {
      database.transaction(() -> database.getSchema().createEdgeType("SubE", 1).addSuperType("E"));

      database.begin();
      database.command("opencypher", MERGE).close();
      commitFromAnotherThread("MATCH (a:V {id: 1}), (b:V {id: 2}) CREATE (a)-[:SubE {uuid: 'x'}]->(b)");
      assertThatThrownBy(() -> database.commit()).isInstanceOf(ConcurrentModificationException.class);

      database.transaction(() -> database.command("opencypher", MERGE).close());
      assertThat(count("MATCH (a:V {id: 1})-[e:E {uuid: 'x'}]->(b:V {id: 2}) RETURN count(e) AS c")).isEqualTo(1L);
    }

    // Regression: #12483
    /**
     * The values are compared as stored: an INTEGER key the MERGE looks up by a LONG parameter and the concurrent statement writes as
     * a whole DOUBLE is the same key.
     */
    @Test
    void theSameKeyWrittenInAnotherNumericFormRefusesTheMerge() throws Exception {
      database.transaction(() -> {
        database.getSchema().createEdgeType("N", 1).createProperty("n", Type.INTEGER);
        database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "N", "n");
      });

      final String merge = "MATCH (a:V {id: 1}), (b:V {id: 2}) MERGE (a)-[e:N {n: $n}]->(b)";
      database.begin();
      database.command("opencypher", merge, Map.of("n", 7L)).close();
      commitFromAnotherThread("MATCH (a:V {id: 1}), (b:V {id: 2}) CREATE (a)-[:N {n: 7.0}]->(b)");
      assertThatThrownBy(() -> database.commit()).isInstanceOf(ConcurrentModificationException.class);

      database.transaction(() -> database.command("opencypher", merge, Map.of("n", 7L)).close());
      assertThat(count("MATCH (a:V {id: 1})-[e:N]->(b:V {id: 2}) RETURN count(e) AS c")).isEqualTo(1L);
    }

    // Regression: #12483
    /** A DATE key looked up by a {@code date()} and written by the concurrent statement as text is the same key once stored. */
    @Test
    void theSameDateKeyWrittenAsTextRefusesTheMerge() throws Exception {
      database.transaction(() -> {
        database.getSchema().createEdgeType("D", 1).createProperty("d", Type.DATE);
        database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "D", "d");
      });

      final String merge = "MATCH (a:V {id: 1}), (b:V {id: 2}) MERGE (a)-[e:D {d: date('2024-03-01')}]->(b)";
      database.begin();
      database.command("opencypher", merge).close();
      commitFromAnotherThread("MATCH (a:V {id: 1}), (b:V {id: 2}) CREATE (a)-[:D {d: '2024-03-01'}]->(b)");
      assertThatThrownBy(() -> database.commit()).isInstanceOf(ConcurrentModificationException.class);

      database.transaction(() -> database.command("opencypher", merge).close());
      assertThat(count("MATCH (a:V {id: 1})-[e:D]->(b:V {id: 2}) RETURN count(e) AS c")).isEqualTo(1L);
    }

    // Regression: #12483
    /**
     * An index registered on the type after a transaction created a relationship of it: the reconciliation indexes the relationship at
     * its commit, so a MERGE answered by the new index meanwhile has to be refused by its key as well.
     */
    @Test
    void aRelationshipCreatedBeforeItsTypeWasIndexedRefusesAMergeAnsweredByTheNewIndex() throws Exception {
      database.transaction(() -> database.getSchema().createEdgeType("F", 1).createProperty("k", Type.STRING));

      final CountDownLatch created = new CountDownLatch(1);
      final CountDownLatch commit = new CountDownLatch(1);
      final AtomicReference<Throwable> error = new AtomicReference<>();
      final Thread creator = new Thread(() -> {
        try {
          database.transaction(() -> {
            database.command("opencypher", "MATCH (a:V {id: 1}), (b:V {id: 2}) CREATE (a)-[:F {k: 'x'}]->(b)").close();
            created.countDown();
            try {
              commit.await(30, TimeUnit.SECONDS);
            } catch (final InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          });
        } catch (final Throwable e) {
          error.set(e);
        }
      });
      creator.start();
      assertThat(created.await(30, TimeUnit.SECONDS)).isTrue();

      database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "F", "k");

      final String merge = "MATCH (a:V {id: 1}), (b:V {id: 2}) MERGE (a)-[e:F {k: 'x'}]->(b)";
      database.begin();
      database.command("opencypher", merge).close();
      commit.countDown();
      creator.join();
      assertThat(error.get()).isNull();
      assertThatThrownBy(() -> database.commit()).isInstanceOf(ConcurrentModificationException.class);

      database.transaction(() -> database.command("opencypher", merge).close());
      assertThat(count("MATCH (a:V {id: 1})-[e:F]->(b:V {id: 2}) RETURN count(e) AS c")).isEqualTo(1L);
    }

    // Regression: #12483
    @Test
    void anExistingRelationshipIsMatchedThroughTheIndexAndUpdated() {
      database.transaction(() -> database.command("opencypher",
          "MATCH (a:V {id: 1}), (b:V {id: 2}) CREATE (a)-[:E {uuid: 'x', f: 0}]->(b)").close());
      database.transaction(() -> database.command("opencypher", MERGE).close());
      assertThat(count("MATCH (a:V {id: 1})-[e:E {uuid: 'x'}]->(b:V {id: 2}) RETURN count(e) AS c")).isEqualTo(1L);
      assertThat(count("MATCH (a:V {id: 1})-[e:E {uuid: 'x'}]->(b:V {id: 2}) RETURN e.f AS c")).isEqualTo(1L);

      // the same key between other nodes, or the other way round, is another relationship
      database.transaction(() -> database.command("opencypher", "MATCH (a:V {id: 2}), (b:V {id: 1}) MERGE (a)-[e:E {uuid: 'x'}]->(b)").close());
      database.transaction(() -> database.command("opencypher", "MATCH (a:V {id: 1}), (b:V {id: 3}) MERGE (a)-[e:E {uuid: 'x'}]->(b)").close());
      assertThat(count("MATCH ()-[e:E {uuid: 'x'}]->() RETURN count(e) AS c")).isEqualTo(3L);

      // an undirected MERGE matches it whichever way it points
      database.transaction(() -> database.command("opencypher", "MATCH (a:V {id: 3}), (b:V {id: 1}) MERGE (a)-[e:E {uuid: 'x'}]-(b)").close());
      assertThat(count("MATCH ()-[e:E {uuid: 'x'}]->() RETURN count(e) AS c")).isEqualTo(3L);

      // a property of the pattern the index does not cover is still compared
      database.transaction(() -> database.command("opencypher",
          "MATCH (a:V {id: 1}), (b:V {id: 2}) MERGE (a)-[e:E {uuid: 'x', f: 2}]->(b)").close());
      assertThat(count("MATCH (a:V {id: 1})-[e:E {uuid: 'x'}]->(b:V {id: 2}) RETURN count(e) AS c")).isEqualTo(2L);
    }

    // Regression: #12483
    /** A relationship a previous row of the same statement created is found through the index, as the walk found it. */
    @Test
    void aRelationshipCreatedEarlierInTheTransactionIsFound() {
      database.transaction(() -> {
        database.command("opencypher", "UNWIND [1, 2, 3] AS i MATCH (a:V {id: 1}), (b:V {id: 2}) MERGE (a)-[e:E {uuid: 'x'}]->(b)")
            .close();
        database.command("opencypher", MERGE).close();
      });
      assertThat(count("MATCH (a:V {id: 1})-[e:E {uuid: 'x'}]->(b:V {id: 2}) RETURN count(e) AS c")).isEqualTo(1L);
    }

    // Regression: #12483
    /** A relationship deleted in the transaction is not matched, so it is created again, as the walk did. */
    @Test
    void aRelationshipDeletedInTheTransactionIsNotMatched() {
      database.transaction(() -> database.command("opencypher", MERGE).close());
      database.transaction(() -> {
        database.command("opencypher", "MATCH ()-[e:E {uuid: 'x'}]->() DELETE e").close();
        database.command("opencypher", MERGE).close();
      });
      assertThat(count("MATCH (a:V {id: 1})-[e:E {uuid: 'x'}]->(b:V {id: 2}) RETURN count(e) AS c")).isEqualTo(1L);
    }

    // Regression: #12483
    /** An index whose key the pattern covers only in part keeps the walk, which answers the same. */
    @Test
    void aPrefixOfACompositeIndexKeepsTheWalk() {
      database.transaction(() -> {
        database.getSchema().createEdgeType("C", 1).createProperty("k1", Type.STRING);
        database.getSchema().getType("C").createProperty("k2", Type.STRING);
        database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "C", "k1", "k2");
        database.command("opencypher", "MATCH (a:V {id: 1}), (b:V {id: 2}) CREATE (a)-[:C {k1: 'p', k2: 'q'}]->(b)").close();
      });
      database.transaction(() -> database.command("opencypher", "MATCH (a:V {id: 1}), (b:V {id: 2}) MERGE (a)-[:C {k1: 'p'}]->(b)").close());
      assertThat(count("MATCH (a:V {id: 1})-[e:C]->(b:V {id: 2}) RETURN count(e) AS c")).isEqualTo(1L);
    }

    // Regression: #12483
    /**
     * The load of the issue, smaller: writers MERGE-ing relationships with unique keys between shared vertices, each batch in one
     * transaction and retried when refused. Every relationship is stored once, reachable from both ends.
     */
    @Test
    void concurrentMergeBatchesStoreEveryRelationshipOnce() throws Exception {
      final int writers = 4;
      final int batches = 12;
      final int batchSize = 40;
      final ExecutorService pool = Executors.newFixedThreadPool(writers);
      try {
        final List<Future<?>> futures = new ArrayList<>();
        for (int b = 0; b < batches; b++) {
          final List<List<Object>> rows = new ArrayList<>();
          for (int i = 0; i < batchSize; i++)
            rows.add(List.of(i % 6, (i * 7 + b) % 6, "b" + b + "-" + i));
          futures.add(pool.submit(() -> {
            for (int attempt = 0; ; attempt++) {
              try {
                database.transaction(() -> database.command("opencypher",
                    "UNWIND $rows AS r MATCH (a:V {id: r[0]}), (b:V {id: r[1]}) MERGE (a)-[e:E {uuid: r[2]}]->(b)", Map.of("rows", rows))
                    .close(), false, 0);
                return;
              } catch (final NeedRetryException e) {
                if (attempt > 500)
                  throw e;
              }
            }
          }));
        }
        for (final Future<?> future : futures)
          future.get(120, TimeUnit.SECONDS);
      } finally {
        pool.shutdownNow();
      }

      final long expected = (long) batches * batchSize;
      assertThat(count("MATCH ()-[e:E]->() RETURN count(e) AS c")).isEqualTo(expected);
      assertThat(count("MATCH ()-[e:E]->() RETURN count(DISTINCT e.uuid) AS c")).isEqualTo(expected);
      assertThat(count("MATCH (a:V)-[e:E]->() RETURN count(e) AS c")).isEqualTo(expected);
      assertThat(count("MATCH ()-[e:E]->(b:V) RETURN count(e) AS c")).isEqualTo(expected);
    }

    private long count(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    private void commitFromAnotherThread(final String command) throws InterruptedException {
      final AtomicReference<Throwable> error = new AtomicReference<>();
      final Thread thread = new Thread(() -> {
        try {
          database.transaction(() -> database.command("opencypher", command).close());
        } catch (final Throwable e) {
          error.set(e);
        }
      });
      thread.start();
      thread.join();
      assertThat(error.get()).isNull();
    }
  }

  /**
   * Issue #12483: the existence check of a MERGE between two bound nodes answered from an index of the relationship's type loads a
   * record only when the key exists, where the walk it replaces loads every relationship of the type on the list. For a user who may
   * not read the type the index answer would refuse only an existing key, telling it whether the type it may not read holds the value,
   * so such a user is answered by the walk: the same answer whatever the value.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class MergeRelationshipByIndexAcl {
    private static final String PATH = "target/databases/CypherMergeRelationshipRegressionTest-byIndexAcl";

    private DatabaseFactory factory;
    private Database        database;

    @BeforeEach
    void createGraph() {
      // Without a security manager the engine asks no file permission at all, whatever user is bound
      factory = new DatabaseFactory(PATH).setSecurity(db -> {
      });
      if (factory.exists())
        factory.open().drop();
      database = factory.create();

      database.transaction(() -> {
        database.getSchema().createVertexType("V", 1).createProperty("id", Type.INTEGER);
        database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "V", "id");
        database.getSchema().createEdgeType("E", 1).createProperty("uuid", Type.STRING);
        database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "E", "uuid");
        database.newVertex("V").set("id", 1).save();
        database.newVertex("V").set("id", 2).save();
        database.command("opencypher", "MATCH (a:V {id: 1}), (b:V {id: 2}) CREATE (a)-[:E {uuid: 'secret'}]->(b)").close();
      });
    }

    @AfterEach
    void dropDatabase() {
      unbind();
      if (database.isTransactionActive())
        database.rollback();
      database.drop();
      factory.close();
    }

    // Regression: #12483
    @Test
    void aUserWhoMayNotReadTheTypeIsAnsweredTheSameWhetherOrNotTheKeyExists() {
      bindUserDenyingReadsOf("E");
      final String existing = outcomeOf("secret");
      final String missing = outcomeOf("guess");
      unbind();

      // the walk loads the relationship already on the list, which the user may not read, whatever the value looked for
      assertThat(existing).isEqualTo(SecurityException.class.getName());
      assertThat(missing).isEqualTo(existing);
    }

    // Regression: #12483
    /**
     * An index a super type declares holds the records of every type under it: a lookup for a readable type loads those of an unreadable
     * sibling before it filters them by label, and would refuse only when the sibling holds the value. The walk answers instead.
     */
    @Test
    void aSiblingTheUserMayNotReadUnderAnIndexedSuperTypeDoesNotTellWhetherItHoldsTheKey() {
      database.transaction(() -> {
        database.getSchema().createEdgeType("Parent", 1).createProperty("uuid", Type.STRING);
        database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "Parent", "uuid");
        database.getSchema().createEdgeType("Child", 1).addSuperType("Parent");
        database.getSchema().createEdgeType("Sibling", 1).addSuperType("Parent");
        database.command("opencypher", "MATCH (a:V {id: 1}), (b:V {id: 2}) CREATE (a)-[:Sibling {uuid: 'hidden'}]->(b)").close();
      });

      bindUserDenyingReadsOf("Sibling");
      final String existing = outcomeOf("Child", "hidden");
      final String missing = outcomeOf("Child", "absent");
      unbind();

      assertThat(existing).isEqualTo("ok");
      assertThat(missing).isEqualTo(existing);
    }

    // Regression: #12483
    /**
     * A user granted some buckets of a type and not others: the lookup loads a record from whichever bucket holds it, so one unreadable
     * bucket is enough for the walk to answer.
     */
    @Test
    void anUnreadableBucketOfAPartlyReadableTypeDoesNotTellWhetherItHoldsTheKey() {
      final RID[] hidden = new RID[1];
      database.transaction(() -> {
        database.getSchema().createEdgeType("Parent", 1).createProperty("uuid", Type.STRING);
        database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "Parent", "uuid");
        database.getSchema().createEdgeType("Child", 1).addSuperType("Parent");
        database.getSchema().createEdgeType("Sibling", 2).addSuperType("Parent");
        hidden[0] = database.command("opencypher", "MATCH (a:V {id: 1}), (b:V {id: 2}) CREATE (a)-[e:Sibling {uuid: 'hidden'}]->(b) RETURN e")
            .next().<Identifiable>getProperty("e").getIdentity();
      });

      // only the bucket of Sibling that holds the relationship is denied: the other one, and so the type, reads as accessible
      bindUserDenyingBuckets(Set.of(hidden[0].getBucketId()));
      final String existing = outcomeOf("Child", "hidden");
      final String missing = outcomeOf("Child", "absent");
      unbind();

      assertThat(existing).isEqualTo("ok");
      assertThat(missing).isEqualTo(existing);
    }

    // Regression: #12483
    /** A user who may read the type is answered by the index: the existing relationship is matched, the missing one created. */
    @Test
    void aUserWhoMayReadTheTypeMergesThroughTheIndex() {
      bindUserDenyingReadsOf("Other");
      assertThat(outcomeOf("secret")).isEqualTo("ok");
      assertThat(outcomeOf("guess")).isEqualTo("ok");
      unbind();

      database.transaction(() -> {
        assertThat(database.query("opencypher", "MATCH ()-[e:E]->() RETURN count(e) AS c").next().<Number>getProperty("c").longValue())
            .isEqualTo(2L);
      });
    }

    private String outcomeOf(final String uuid) {
      return outcomeOf("E", uuid);
    }

    private String outcomeOf(final String type, final String uuid) {
      try {
        database.transaction(() -> database.command("opencypher",
            "MATCH (a:V {id: 1}), (b:V {id: 2}) MERGE (a)-[e:" + type + " {uuid: '" + uuid + "'}]->(b)").close());
        return "ok";
      } catch (final RuntimeException e) {
        if (database.isTransactionActive())
          database.rollback();
        return e.getClass().getName();
      }
    }

    private void unbind() {
      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
    }

    /** Binds a user who may do anything but read the records of {@code deniedType}. */
    private void bindUserDenyingReadsOf(final String deniedType) {
      final Set<Integer> deniedBucketIds = new HashSet<>();
      if (database.getSchema().existsType(deniedType))
        deniedBucketIds.addAll(database.getSchema().getType(deniedType).getBucketIds(false));
      bindUser(deniedBucketIds, deniedType);
    }

    /** Binds a user who may do anything but read the records of {@code deniedBucketIds}, every type readable as a whole. */
    private void bindUserDenyingBuckets(final Set<Integer> deniedBucketIds) {
      bindUser(deniedBucketIds, null);
    }

    private void bindUser(final Set<Integer> deniedBucketIds, final String deniedType) {

      final SecurityDatabaseUser user = new SecurityDatabaseUser() {
        @Override
        public String getName() {
          return "scoped";
        }

        @Override
        public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
          return true;
        }

        @Override
        public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
          return access != ACCESS.READ_RECORD || !deniedBucketIds.contains(fileId);
        }

        @Override
        public boolean requestAccessOnType(final String typeName, final ACCESS access) {
          return access != ACCESS.READ_RECORD || deniedType == null || !deniedType.equals(typeName);
        }

        @Override
        public long getResultSetLimit() {
          return -1;
        }

        @Override
        public long getReadTimeout() {
          return -1;
        }
      };
      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(user);
    }
  }

  /**
   * Regression test for GitHub issue #7174: {@code CALL merge.relationship(a, 'U', {}, {}, b)} created a second
   * edge for a pair it had already merged.
   * <p>
   * The existence check walked {@code startNode.getEdges(OUT, type)} on the vertex instance the row carried.
   * That instance was loaded before the rows ahead of it applied their merges, and appending the first edge of
   * a direction rewrites the vertex record's edge-list head pointer, so the check looked at a pre-append
   * snapshot and concluded the edge was missing. The MERGE clause on the identical rows was already correct -
   * {@code MergeStep} re-reads the anchor by RID (issue #6461) - and the procedure now shares that re-read.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class MergeRelationshipProcedureStaleAnchor {
    /**
     * 120 {@code C} vertices cross-joined with two {@code A} vertices: 240 rows, spanning several of the
     * pipeline's 100-row pull batches, over only two distinct {@code (a, b)} pairs.
     */
    private static final String MANY_ROWS_TWO_PAIRS = "MATCH (c:C), (a:A), (b:B)\n";

    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/cypher-merge-relationship-stale-anchor-7174").create();
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:A {id: 1}), (:A {id: 2}), (:B {id: 3})");
        database.command("opencypher", "UNWIND range(1, 120) AS i CREATE (:C {id: i})");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #7174
    @Test
    void mergeRelationshipCreatesOneEdgePerPairHoweverManyRowsReachIt() {
      assertThat(rowsOf(MANY_ROWS_TWO_PAIRS + "CALL merge.relationship(a, 'U', {}, {}, b) YIELD rel RETURN rel"))
          .isEqualTo(240);
      assertThat(edgeCount("U")).as("two distinct (a, b) pairs, so two edges").isEqualTo(2);
    }

    // Regression: #7174
    /** The MERGE clause was already right on these rows; the procedure must not disagree with it. */
    @Test
    void theMergeClauseAgreesWithTheProcedure() {
      database.command("opencypher", MANY_ROWS_TWO_PAIRS + "MERGE (a)-[:V]->(b)").close();
      assertThat(edgeCount("V")).isEqualTo(2);
    }

    // Regression: #7174
    /** A second run must find what the first one created rather than merging a fresh pair of edges. */
    @Test
    void aSecondRunMergesNothingNew() {
      database.command("opencypher", MANY_ROWS_TWO_PAIRS + "CALL merge.relationship(a, 'U', {}, {}, b) YIELD rel RETURN rel")
          .close();
      database.command("opencypher", MANY_ROWS_TWO_PAIRS + "CALL merge.relationship(a, 'U', {}, {}, b) YIELD rel RETURN rel")
          .close();
      assertThat(edgeCount("U")).isEqualTo(2);
    }

    // Regression: #7174
    /**
     * Distinct match properties still merge into distinct edges. This is the other half of the re-read: the
     * append writes the vertex record's edge-list head pointer back, so doing it on the row's stale instance
     * would drop the edges the rows before it appended, and 240 distinct merges would not end up as 240 edges.
     */
    @Test
    void matchPropertiesStillSeparateTheEdges() {
      database.command("opencypher", MANY_ROWS_TWO_PAIRS
          + "CALL merge.relationship(a, 'W', {kind: c.id}, {}, b) YIELD rel RETURN rel").close();
      assertThat(edgeCount("W")).as("two pairs x 120 distinct match-property values").isEqualTo(240);

      database.command("opencypher", MANY_ROWS_TWO_PAIRS
          + "CALL merge.relationship(a, 'W', {kind: c.id}, {}, b) YIELD rel RETURN rel").close();
      assertThat(edgeCount("W")).as("a second run finds every one of them").isEqualTo(240);
    }

    private long rowsOf(final String query) {
      long rows = 0;
      try (final ResultSet resultSet = database.command("opencypher", query)) {
        while (resultSet.hasNext()) {
          resultSet.next();
          ++rows;
        }
      }
      return rows;
    }

    private long edgeCount(final String type) {
      try (final ResultSet resultSet = database.query("opencypher",
          "MATCH ()-[r:" + type + "]->() RETURN count(*) AS c")) {
        return ((Number) resultSet.next().getProperty("c")).longValue();
      }
    }
  }

  /**
   * Regression test for GitHub issue #13117: an undirected MERGE walks the outgoing and then the incoming edges of a vertex, and
   * a self-loop is stored in both lists, so a loop that already existed was answered twice. A loop is one relationship, answered
   * once, as MATCH and Neo4j answer it.
   */
  @Nested
  class MergeUndirectedSelfLoop {
    private Database database;

    @BeforeEach
    void setUp() {
      final String path = "./target/databases/cypher-merge-undirected-selfloop-13117";
      // A run aborted before its tearDown leaves the directory behind
      FileUtils.deleteRecursively(new File(path));
      database = new DatabaseFactory(path).create();
      database.getSchema().createVertexType("E");
      database.getSchema().createEdgeType("R");
      database.transaction(() -> database.command("opencypher", "CREATE (a:E {k:'x'})-[:R]->(a)"));
    }

    @AfterEach
    void tearDown() {
      if (database != null)
        database.drop();
    }

    private long rows(final String query) {
      final long[] count = new long[1];
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query)) {
          while (rs.hasNext()) {
            rs.next();
            count[0]++;
          }
        }
      });
      return count[0];
    }

    private long relationships() {
      try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r:R]->() RETURN count(r) AS c")) {
        return rs.next().<Number>getProperty("c").longValue();
      }
    }

    // Regression: #13117
    @Test
    void matchAnswersTheLoopOnce() {
      assertThat(rows("MATCH (a:E {k:'x'}) MATCH (b:E {k:'x'}) MATCH (a)-[r:R]-(b) RETURN r")).isEqualTo(1);
    }

    // Regression: #13117
    @Test
    void bothEndsBoundAnswersTheLoopOnce() {
      assertThat(rows("MATCH (a:E {k:'x'}) MATCH (b:E {k:'x'}) MERGE (a)-[r:R]-(b) RETURN r")).isEqualTo(1);
      assertThat(rows("MATCH (a:E {k:'x'}) MERGE (a)-[r:R]-(a) RETURN r")).isEqualTo(1);
      assertThat(relationships()).isEqualTo(1);
    }

    // Regression: #13117
    // The bound end is on the right, so MERGE walks leftwards from it (walkLeft)
    @Test
    void rightEndBoundAnswersTheLoopOnce() {
      assertThat(rows("MATCH (b:E {k:'x'}) MERGE (a:E {k:'x'})-[r:R]-(b) RETURN r")).isEqualTo(1);
      assertThat(relationships()).isEqualTo(1);
    }

    // Regression: #13117
    // The bound end is on the left, so MERGE walks rightwards from it (walkRight)
    @Test
    void leftEndBoundAnswersTheLoopOnce() {
      assertThat(rows("MATCH (a:E {k:'x'}) MERGE (a)-[r:R]-(b:E {k:'x'}) RETURN r")).isEqualTo(1);
      assertThat(relationships()).isEqualTo(1);
    }

    // Regression: #13117
    @Test
    void nothingBoundAnswersTheLoopOnce() {
      assertThat(rows("MERGE (a:E {k:'x'})-[r:R]-(b:E {k:'x'}) RETURN r")).isEqualTo(1);
      assertThat(relationships()).isEqualTo(1);
    }

    // Regression: #13117
    @Test
    void indexedEndAnswersTheLoopOnce() {
      database.command("sql", "CREATE PROPERTY E.k STRING");
      database.command("sql", "CREATE INDEX ON E (k) UNIQUE");
      assertThat(rows("MATCH (a:E {k:'x'}) MERGE (a)-[r:R]-(b:E {k:'x'}) RETURN r")).isEqualTo(1);
      assertThat(rows("MERGE (a:E {k:'x'}) MERGE (b:E {k:'x'}) MERGE (a)-[r:R]-(b) RETURN r")).isEqualTo(1);
      assertThat(relationships()).isEqualTo(1);
    }

    // Regression: #13117
    @Test
    void lightweightLoopIsAnsweredOnce() {
      database.command("sql", "CREATE EDGE TYPE L LIGHTWEIGHT");
      database.transaction(() -> database.command("opencypher", "CREATE (a:E {k:'y'})-[:L]->(a)"));
      assertThat(rows("MATCH (a:E {k:'y'}) MERGE (a)-[r:L]-(a) RETURN r")).isEqualTo(1);
      assertThat(rows("MERGE (a:E {k:'y'})-[r:L]-(b:E {k:'y'}) RETURN r")).isEqualTo(1);
    }

    // Regression: #13117
    @Test
    void onMatchActionRunsOncePerLoop() {
      rows("MATCH (a:E {k:'x'}) MERGE (a)-[r:R]-(a) ON MATCH SET r.c = coalesce(r.c, 0) + 1 RETURN r");
      try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r:R]->() RETURN r.c AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(1);
      }
    }

    // Regression: #13117
    @Test
    void replayedBatchMatchesTheLoopOncePerRow() {
      // The first row finds the loop that the setup created, the second matches it again: one row each
      assertThat(rows("UNWIND [{a:'x', b:'x'}, {a:'x', b:'x'}] AS row MERGE (a:E {k:row.a}) MERGE (b:E {k:row.b}) MERGE (a)-[r:R]-(b) RETURN r"))
          .isEqualTo(2);
      assertThat(relationships()).isEqualTo(1);
    }

    // Regression: #13117
    @Test
    void directedAndDistinctEndpointsAreUntouched() {
      assertThat(rows("MATCH (a:E {k:'x'}) MERGE (a)-[r:R]->(a) RETURN r")).isEqualTo(1);
      assertThat(rows("MATCH (a:E {k:'x'}) MERGE (a)<-[r:R]-(a) RETURN r")).isEqualTo(1);
      database.transaction(() -> database.command("opencypher", "CREATE (:E {k:'p'})-[:R]->(:E {k:'q'})"));
      // An ordinary relationship between two vertices is still one path from either side
      assertThat(rows("MATCH (p:E {k:'p'}), (q:E {k:'q'}) MERGE (p)-[r:R]-(q) RETURN r")).isEqualTo(1);
      assertThat(rows("MATCH (p:E {k:'p'}), (q:E {k:'q'}) MERGE (q)-[r:R]-(p) RETURN r")).isEqualTo(1);
      assertThat(relationships()).isEqualTo(2);
    }
  }

  /**
   * Regression test for #11660: a MERGE that creates the far end of a relationship from a bound node stored it once per concurrent
   * transaction, because the commit check of #11482 covered only a relationship between two nodes that existed. After Neo4j's
   * MergeConcurrencyIT "merge relationship - one bound end node".
   */
  @Nested
  class ConcurrentMergeCreatedEnd {
    private static final int THREADS      = 4;
    private static final int ROUNDS       = 40;
    private static final int MAX_ATTEMPTS = 200;

    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/CypherMergeRelationshipRegressionTest-concurrentCreatedEnd").create();
      database.getSchema().createVertexType("N");
      database.getSchema().createVertexType("M");
      database.getSchema().createEdgeType("T");
      database.getSchema().createEdgeType("OTHER");
      database.transaction(() -> {
        database.command("opencypher", "UNWIND range(0, $n - 1) AS i CREATE (:N {uuid: 'n' + toString(i)})", Map.of("n", ROUNDS));
        // an edge list already on every anchor, as on a vertex of a loaded graph
        database.command("opencypher", "MATCH (n:N) CREATE (n)-[:OTHER]->(:M {k: -1})");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        if (database.isTransactionActive())
          database.rollback();
        database.drop();
        database = null;
      }
    }

    // Regression: #11660
    /** Neo4j's scenario: MERGE (n)-[:T]-(m) from one bound node, written by every client, leaves one relationship. */
    @Test
    void concurrentMergeCreatingTheFarEndStoresItOnce() throws Exception {
      runConcurrently(i -> "MATCH (n:N {uuid: 'n" + i + "'}) MERGE (n)-[r:T]-(m)");
      assertOneTPerAnchor();
    }

    // Regression: #11660
    @Test
    void concurrentMergeCreatingALabelledFarEndWithPropertiesStoresItOnce() throws Exception {
      runConcurrently(i -> "MATCH (n:N {uuid: 'n" + i + "'}) MERGE (n)-[r:T {w: 1}]->(m:M {k: 1})",
          i -> "MATCH (n:N {uuid: 'n" + i + "'}) MERGE (m:M {k: 1})<-[r:T {w: 1}]-(n)");
      assertOneTPerAnchor();
    }

    // Regression: #11660
    /** A pattern-less MERGE matches the far end another one created with properties: whichever commits second finds it. */
    @Test
    void aMergeWithoutPropertiesFindsTheOneCreatedWithThem() throws Exception {
      runConcurrently(i -> "MATCH (n:N {uuid: 'n" + i + "'}) MERGE (n)-[r:T]->(m:M {k: 1})",
          i -> "MATCH (n:N {uuid: 'n" + i + "'}) MERGE (n)-[r:T]->(m)");
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (n:N) OPTIONAL MATCH (n)-[r:T]->() WITH n, count(r) AS c RETURN min(c) AS least, max(c) AS most")) {
        final Result row = rs.next();
        assertThat(((Number) row.getProperty("least")).intValue()).isGreaterThanOrEqualTo(1);
        // the pattern-less MERGE committed first leaves room for the labelled one's own path, never for a third
        assertThat(((Number) row.getProperty("most")).intValue()).isLessThanOrEqualTo(2);
      }
    }

    // Regression: #11660
    /**
     * Different far ends are different relationships: they are all stored, and the commit check does not refuse one for another.
     * A key that ignored the far end would refuse all but one client every round, about {@code (THREADS - 1) * ROUNDS} retries.
     */
    @Test
    void mergesCreatingDifferentFarEndsAreNotRefused() throws Exception {
      final int retries = runConcurrently(i -> "MATCH (n:N {uuid: 'n0'}) MERGE (n)-[r:T]->(m:M {k: " + i + " * 10 + $t})");
      try (final ResultSet rs = database.query("opencypher", "MATCH (:N {uuid: 'n0'})-[r:T]->() RETURN count(r) AS c")) {
        assertThat(((Number) rs.next().getProperty("c")).intValue()).isEqualTo(ROUNDS * THREADS);
      }
      assertThat(retries).isLessThan(ROUNDS);
    }

    // Regression: #11660
    /**
     * A MERGE that creates its far end is refused at commit when a concurrent MERGE between two existing nodes committed meanwhile a
     * relationship from the same node that its pattern matches, so its retry finds that path instead of storing a second one. Each
     * spelling of the creating MERGE runs on its own anchor; the other MERGE commits between its statement and its commit.
     */
    @Test
    void aMergeCreatingTheFarEndIsRefusedByAConcurrentMergeToAnExistingMatch() throws Exception {
      assertCreatorRefused(List.of("MERGE (n)-[r:T]->(m:M {k: 1})", "MERGE (m:M {k: 1})<-[r:T]-(n)", "MERGE (n)-[r:T]-(m:M {k: 1})"),
          "MATCH (n:N {uuid: $uuid}), (b:M {existing: $uuid}) MERGE (n)-[:T]->(b)");
    }

    // Regression: #11660
    /** The anchor is the TARGET of the concurrent MERGE between existing nodes: the keys marked for the to-vertex are checked. */
    @Test
    void aMergeCreatingTheFarEndIsRefusedByAConcurrentMergeIntoTheAnchor() throws Exception {
      assertCreatorRefused(List.of("MERGE (n)<-[r:T]-(m:M {k: 1})", "MERGE (m:M {k: 1})-[r:T]->(n)", "MERGE (n)-[r:T]-(m:M {k: 1})"),
          "MATCH (n:N {uuid: $uuid}), (b:M {existing: $uuid}) MERGE (b)-[:T]->(n)");
    }

    // Regression: #11660
    /** The same relationship created by merge.relationship is found by the creating MERGE after its retry. */
    @Test
    void aMergeCreatingTheFarEndIsRefusedByAConcurrentMergeRelationshipProcedure() throws Exception {
      assertCreatorRefused(List.of("MERGE (n)-[r:T]->(m:M {k: 1})"),
          "MATCH (n:N {uuid: $uuid}), (b:M {existing: $uuid}) CALL merge.relationship(n, 'T', {}, {}, b) YIELD rel RETURN rel");
    }

    // Regression: #11660
    /** SQL CREATE EDGE ... IF NOT EXISTS between existing nodes marks the same keys as a MERGE between existing nodes. */
    @Test
    void aMergeCreatingTheFarEndIsRefusedByAConcurrentCreateEdgeIfNotExists() throws Exception {
      assertCreatorRefused(List.of("MERGE (n)-[r:T]->(m:M {k: 1})"),
          "CREATE EDGE T FROM (SELECT FROM N WHERE uuid = :uuid) TO (SELECT FROM M WHERE existing = :uuid) IF NOT EXISTS", "sql");
    }

    private void assertCreatorRefused(final List<String> creators, final String concurrent) throws Exception {
      assertCreatorRefused(creators, concurrent, "opencypher");
    }

    private void assertCreatorRefused(final List<String> creators, final String concurrent, final String concurrentLanguage)
        throws Exception {
      final ExecutorService executor = Executors.newSingleThreadExecutor();
      try {
        for (int i = 0; i < creators.size(); i++) {
          final Map<String, Object> params = Map.of("uuid", "n" + i);
          final String create = "MATCH (n:N {uuid: $uuid}) " + creators.get(i);
          database.transaction(() -> database.command("opencypher", "CREATE (:M {k: 1, existing: $uuid})", params));

          database.begin();
          database.command("opencypher", create, params);
          executor.submit(() -> database.transaction(() -> database.command(concurrentLanguage, concurrent, params))).get(30, TimeUnit.SECONDS);
          assertThatThrownBy(() -> database.commit()).isInstanceOf(NeedRetryException.class);

          database.transaction(() -> database.command("opencypher", create, params));
          try (final ResultSet rs = database.query("opencypher",
              "MATCH (:N {uuid: $uuid})-[r:T]-(m) RETURN count(r) AS c, collect(m.existing) AS ends", params)) {
            final Result row = rs.next();
            assertThat(((Number) row.getProperty("c")).intValue()).as(creators.get(i)).isEqualTo(1);
            assertThat(row.<List<Object>>getProperty("ends")).as(creators.get(i)).containsExactly("n" + i);
          }
        }
      } finally {
        executor.shutdownNow();
      }
    }

    private void assertOneTPerAnchor() {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (n:N) OPTIONAL MATCH (n)-[r:T]-() WITH n, count(r) AS c RETURN min(c) AS least, max(c) AS most")) {
        final Result row = rs.next();
        assertThat(((Number) row.getProperty("least")).intValue()).isEqualTo(1);
        assertThat(((Number) row.getProperty("most")).intValue()).isEqualTo(1);
      }
    }

    /**
     * Every statement is run by {@link #THREADS} clients released together by a barrier, each in a transaction of its own retried on
     * a retryable conflict. The statements alternate between the given spellings by thread; {@code $t} is the thread number.
     *
     * @return how many attempts had to be retried
     */
    @SafeVarargs
    private int runConcurrently(final IntFunction<String>... statements) throws Exception {
      final CyclicBarrier barrier = new CyclicBarrier(THREADS);
      final ExecutorService executor = Executors.newFixedThreadPool(THREADS);
      try {
        final List<Future<Integer>> futures = new ArrayList<>();
        for (int t = 0; t < THREADS; t++) {
          final IntFunction<String> statement = statements[t % statements.length];
          final int thread = t;
          futures.add(executor.submit(() -> {
            int retries = 0;
            for (int i = 0; i < ROUNDS; i++) {
              barrier.await(30, TimeUnit.SECONDS);
              final String command = statement.apply(i);
              for (int attempt = 0; ; attempt++) {
                try {
                  database.transaction(() -> database.command("opencypher", command, Map.of("t", thread)), false, 1);
                  break;
                } catch (final NeedRetryException e) {
                  if (attempt >= MAX_ATTEMPTS)
                    throw e;
                  ++retries;
                }
              }
            }
            return retries;
          }));
        }
        int retries = 0;
        for (final Future<Integer> future : futures)
          retries += future.get(5, TimeUnit.MINUTES);
        return retries;
      } finally {
        executor.shutdownNow();
        executor.awaitTermination(30, TimeUnit.SECONDS);
      }
    }
  }

  /**
   * Issue #11782: a MERGE that created a relationship between two existing vertices must be refused at commit only by a concurrent
   * commit of the same relationship. The registry that checks it keeps 16,384 stripes, and a commit of ANY relationship whose key
   * fell in the same stripe refused it, so the refusals grew with the square of the relationships per transaction.
   */
  @Nested
  class MergeKeyStripeCollision extends TestHelper {
    private static final int LEAVES = 1_000;

    // Regression: #11782
    @Test
    void aMergeIsNotRefusedByAConcurrentMergeOfAnotherRelationshipInTheSameStripe() throws Exception {
      database.getSchema().createVertexType("N");
      database.getSchema().createEdgeType("R");
      database.transaction(() -> database.command("opencypher",
          "CREATE (:N {k: 'hub1'}), (:N {k: 'hub2'}) WITH 1 AS one UNWIND range(0, $n - 1) AS i CREATE (:N {k: 'leaf' + toString(i)})",
          Map.of("n", LEAVES)));

      final Map<String, RID> rids = new HashMap<>();
      try (final ResultSet rows = database.query("sql", "SELECT k, @rid AS rid FROM N")) {
        rows.stream().forEach(row -> rids.put(row.getProperty("k"), row.getProperty("rid")));
      }

      // Two relationships no transaction creates twice, one to each hub, whose keys share a stripe
      final Map<Integer, String> toHub1ByStripe = new HashMap<>();
      for (int i = 0; i < LEAVES; i++)
        toHub1ByStripe.put(MergedEdgeRegistry.stripeOf(rids.get("leaf" + i), rids.get("hub1"), "R", null), "leaf" + i);
      String firstLeaf = null;
      String secondLeaf = null;
      for (int i = 0; i < LEAVES && firstLeaf == null; i++) {
        final String leaf = toHub1ByStripe.get(MergedEdgeRegistry.stripeOf(rids.get("leaf" + i), rids.get("hub2"), "R", null));
        if (leaf != null && !leaf.equals("leaf" + i)) {
          firstLeaf = leaf;
          secondLeaf = "leaf" + i;
        }
      }
      assertThat(firstLeaf).as("1,000 leaves per hub give two keys in one of the 16,384 stripes").isNotNull();

      final String merge = "MATCH (a:N {k: $leaf}), (h:N {k: $hub}) MERGE (a)-[:R]->(h)";
      final CountDownLatch merged = new CountDownLatch(1);
      final CountDownLatch otherCommitted = new CountDownLatch(1);
      final String leafToHub1 = firstLeaf;
      final FutureTask<Void> first = new FutureTask<>(() -> {
        database.begin();
        database.command("opencypher", merge, Map.of("leaf", leafToHub1, "hub", "hub1"));
        merged.countDown();
        otherCommitted.await(60, TimeUnit.SECONDS);
        database.commit();
        return null;
      });
      new Thread(first).start();

      try {
        assertThat(merged.await(30, TimeUnit.SECONDS)).isTrue();
        final String leafToHub2 = secondLeaf;
        database.transaction(() -> database.command("opencypher", merge, Map.of("leaf", leafToHub2, "hub", "hub2")));
      } finally {
        // Whatever happened above, the background transaction is released, so it cannot outlive the database
        otherCommitted.countDown();
      }
      first.get(30, TimeUnit.SECONDS);

      try (final ResultSet rows = database.query("opencypher", "MATCH (:N)-[r:R]->(:N) RETURN count(r) AS c")) {
        assertThat(rows.next().<Number>getProperty("c").intValue()).isEqualTo(2);
      }
    }
  }
}
