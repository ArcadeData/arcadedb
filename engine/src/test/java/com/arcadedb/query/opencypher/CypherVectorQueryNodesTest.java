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
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.vector.LSMVectorIndex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.utility.Pair;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * The db.index.vector.queryNodes procedure: pre-filtering, score range, stale candidates and quoting of the schema names it splices.
 * <p>
 * Each nested class holds the regression tests of the GitHub issue its name carries.
 */
class CypherVectorQueryNodesTest {
  /**
   * Issue #8963: {@code db.index.vector.queryNodes} scored COSINE as the raw cosine (down to -1) and DOT_PRODUCT as
   * {@code (3 + dot) / 2} (1 to 2 for unit vectors), while Neo4j's procedure it mirrors returns {@code (1 + cosine) / 2}
   * in [0, 1] for both, and EUCLIDEAN was already {@code 1 / (1 + d^2)}.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue8963VectorQueryNodesScoreRange extends TestHelper {

    @Test
    void cosineScoreIsHalfOfOnePlusCosine() {
      final Map<String, Double> scores = scores("COSINE");
      assertThat(scores.get("same")).isCloseTo(1.0, within(1e-5));
      assertThat(scores.get("orthogonal")).isCloseTo(0.5, within(1e-5));
      assertThat(scores.get("opposite")).isCloseTo(0.0, within(1e-5));
    }

    @Test
    void dotProductScoreIsHalfOfOnePlusDotForUnitVectors() {
      final Map<String, Double> scores = scores("DOT_PRODUCT");
      assertThat(scores.get("same")).isCloseTo(1.0, within(1e-5));
      assertThat(scores.get("orthogonal")).isCloseTo(0.5, within(1e-5));
      assertThat(scores.get("opposite")).isCloseTo(0.0, within(1e-5));
    }

    @Test
    void euclideanScoreIsUnchanged() {
      final Map<String, Double> scores = scores("EUCLIDEAN");
      assertThat(scores.get("same")).isCloseTo(1.0, within(1e-5));
      assertThat(scores.get("orthogonal")).isCloseTo(1.0 / 3.0, within(1e-5));
      assertThat(scores.get("opposite")).isCloseTo(0.2, within(1e-5));
    }

    private Map<String, Double> scores(final String similarity) {
      final String type = "N" + similarity;
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".name STRING");
      database.command("sql", "CREATE PROPERTY " + type + ".vector ARRAY_OF_FLOATS");
      database.command("sql", "CREATE INDEX ON " + type + " (vector) LSM_VECTOR METADATA { \"dimensions\": 2, \"similarity\": \"" + similarity + "\" }");
      database.transaction(() -> {
        database.newVertex(type).set("name", "same", "vector", new float[] { 1f, 0f }).save();
        database.newVertex(type).set("name", "orthogonal", "vector", new float[] { 0f, 1f }).save();
        database.newVertex(type).set("name", "opposite", "vector", new float[] { -1f, 0f }).save();
      });

      final Map<String, Double> result = new LinkedHashMap<>();
      try (final ResultSet rs = database.query("opencypher",
          "CALL db.index.vector.queryNodes('" + type + "[vector]', 3, $v) YIELD node, score RETURN node.name AS name, score",
          Map.of("v", new float[] { 1f, 0f }))) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          result.put(r.getProperty("name"), ((Number) r.getProperty("score")).doubleValue());
        }
      }
      assertThat(result).hasSize(3);
      return result;
    }
  }

  /**
   * Issue #9858: {@code db.index.vector.queryNodes} loaded every candidate the vector index answered with and let a
   * {@code RecordNotFoundException} escape, so a record deleted by a commit that overlapped the search failed the whole
   * query ({@code Neo.ClientError.Statement.EntityNotFound} over Bolt). A stale candidate must be skipped, and the answer
   * topped up to {@code k} live rows, exactly as {@code vectorNeighbors} does (#9368).
   * <p>
   * The overlapping delete is reproduced deterministically by removing records from their bucket only, which leaves their
   * index entries behind - the state a concurrent commit leaves between the index search and the record load.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue9858VectorQueryNodesStaleCandidate extends TestHelper {
    private static final int     COUNT  = 60;
    private static final float[] ORIGIN = { 0f, 0f };

    @Override
    protected boolean isCheckingDatabaseIntegrity() {
      // the tests leave index entries pointing at records they removed from the bucket, on purpose
      return false;
    }

    @Test
    void theNearestCandidatesBeingStaleCostsNoRow() {
      createType(1);
      removeFromBucketOnly("pid < 4");

      assertThat(queryNodes(10)).containsExactly(4, 5, 6, 7, 8, 9, 10, 11, 12, 13);
    }

    @Test
    void aWholeWindowOfStaleCandidatesIsToppedUp() {
      createType(1);
      removeFromBucketOnly("pid < 10");

      assertThat(queryNodes(10)).containsExactly(10, 11, 12, 13, 14, 15, 16, 17, 18, 19);
    }

    @Test
    void anIndexWithFewerLiveRecordsThanKAnswersWhatItHas() {
      createType(1);
      removeFromBucketOnly("pid >= 5");

      assertThat(queryNodes(10)).containsExactly(0, 1, 2, 3, 4);
    }

    @Test
    void staleCandidatesSpreadOverSeveralBucketIndexesAreToppedUp() {
      createType(4);
      removeFromBucketOnly("pid < 6");

      assertThat(queryNodes(10)).containsExactly(6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
    }

    @Test
    void theScoreOfEveryRowIsTheOneOfItsOwnRecord() {
      createType(1);
      removeFromBucketOnly("pid < 3");

      try (final ResultSet rs = database.query("opencypher",
          "CALL db.index.vector.queryNodes('Doc[vector]', 3, $v) YIELD node, score RETURN node.pid AS pid, score", Map.of("v", ORIGIN))) {
        final List<Integer> pids = new ArrayList<>();
        while (rs.hasNext()) {
          final var row = rs.next();
          final int pid = row.getProperty("pid");
          pids.add(pid);
          // EUCLIDEAN: the distance is the squared L2, mapped to 1 / (1 + d)
          assertThat(((Number) row.getProperty("score")).floatValue()).isEqualTo(1.0f / (1.0f + pid * pid));
        }
        assertThat(pids).containsExactly(3, 4, 5);
      }
    }

    private void createType(final int buckets) {
      database.command("sql", "CREATE VERTEX TYPE Doc BUCKETS " + buckets);
      database.command("sql", "CREATE PROPERTY Doc.pid INTEGER");
      database.command("sql", "CREATE PROPERTY Doc.vector ARRAY_OF_FLOATS");
      database.command("sql", "CREATE INDEX ON Doc (vector) LSM_VECTOR METADATA { \"dimensions\": 2, \"similarity\": \"EUCLIDEAN\" }");
      database.transaction(() -> {
        for (int i = 0; i < COUNT; i++)
          database.newVertex("Doc").set("pid", i, "vector", new float[] { i, 0f }).save();
      });
    }

    /** Deletes the matching records from their bucket only, leaving their vector index entries behind. */
    private void removeFromBucketOnly(final String where) {
      final List<RID> stale = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", "SELECT @rid AS rid FROM Doc WHERE " + where)) {
        rs.forEachRemaining(r -> stale.add(r.getProperty("rid")));
      }
      assertThat(stale).isNotEmpty();

      // Build every graph first: a lazy build validates each record and would drop the ones removed below.
      final IndexInternal[] bucketIndexes = ((TypeIndex) database.getSchema().getIndexByName("Doc[vector]")).getIndexesOnBuckets();
      for (final IndexInternal bucketIndex : bucketIndexes)
        ((LSMVectorIndex) bucketIndex).findNeighborsFromVector(ORIGIN, 10);

      database.transaction(() -> {
        for (final RID rid : stale)
          ((LocalBucket) database.getSchema().getBucketById(rid.getBucketId())).deleteRecord(rid);
      });

      // Precondition: the indexes still answer with the removed records, otherwise these tests prove nothing.
      final List<RID> fromIndexes = new ArrayList<>();
      for (final IndexInternal bucketIndex : bucketIndexes)
        ((LSMVectorIndex) bucketIndex).findNeighborsFromVector(ORIGIN, COUNT).forEach(p -> fromIndexes.add(p.getFirst()));
      assertThat(fromIndexes).containsAll(stale);
    }

    private List<Integer> queryNodes(final int k) {
      final List<Integer> pids = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher",
          "CALL db.index.vector.queryNodes('Doc[vector]', " + k + ", $v) YIELD node, score RETURN node.pid AS pid", Map.of("v", ORIGIN))) {
        rs.forEachRemaining(r -> pids.add(r.getProperty("pid")));
      }
      return pids;
    }
  }

  /**
   * Issue #10685: {@code db.index.vector.queryNodes(index, k, vector)} had no filter, so a tenant filter could only be applied
   * to its k results afterwards and a query whose nearest neighbours belong to another tenant answered fewer rows than asked,
   * or none. The optional fourth argument {@code {where: ..., filter: [...]}} restricts the candidates DURING the search, the
   * same pre-filter {@code vector.neighbors} takes.
   * <p>
   * The data reproduces the issue: 900 vectors of tenant b, all nearer the query than any of the 100 of tenant a.
   */
  @Nested
  class Issue10685VectorQueryNodesPreFilter extends TestHelper {
    private static final int                 K      = 10;
    private static final float[]             QUERY  = { 1f, 0f };
    private static final Map<String, Object> PARAMS = Map.of("q", QUERY, "k", K, "tenant", "a");

    @Override
    public void beginTest() {
      database.command("sql", "CREATE VERTEX TYPE Fact");
      database.command("sql", "CREATE PROPERTY Fact.tenant STRING");
      database.command("sql", "CREATE PROPERTY Fact.embedding ARRAY_OF_FLOATS");
      database.command("sql", "CREATE INDEX ON Fact (embedding) LSM_VECTOR METADATA { dimensions: 2, similarity: 'EUCLIDEAN' }");
      database.transaction(() -> {
        // tenant b: on the x axis near the query, every one nearer than any of tenant a
        for (int i = 0; i < 900; i++)
          database.newVertex("Fact").set("tenant", "b", "embedding", new float[] { 1f, i * 0.0001f }).save();
        // tenant a: far up the y axis
        for (int i = 0; i < 100; i++)
          database.newVertex("Fact").set("tenant", "a", "embedding", new float[] { 1f, 5f + i * 0.01f }).save();
      });
    }

    @Test
    void postFilterAfterTheTopKStillAnswersNothing() {
      // the documented three-argument form is unchanged: the filter applies after the top k
      assertThat(tenants("CALL db.index.vector.queryNodes('Fact[embedding]', $k, $q) YIELD node, score "
          + "WITH node WHERE node.tenant = $tenant RETURN node.tenant AS tenant")).isEmpty();
    }

    @Test
    void whereMapPreFiltersTheSearch() {
      final List<String> tenants = tenants("CALL db.index.vector.queryNodes('Fact[embedding]', $k, $q, {where: {tenant: $tenant}}) "
          + "YIELD node, score RETURN node.tenant AS tenant");
      assertThat(tenants).hasSize(K);
      assertThat(tenants).containsOnly("a");
    }

    @Test
    void whereConditionWithNamedParameterPreFiltersTheSearch() {
      final List<String> tenants = tenants("CALL db.index.vector.queryNodes('Fact[embedding]', $k, $q, {where: 'tenant = :tenant'}) "
          + "YIELD node, score RETURN node.tenant AS tenant");
      assertThat(tenants).hasSize(K);
      assertThat(tenants).containsOnly("a");
    }

    @Test
    void filterOfCollectedNodesPreFiltersTheSearch() {
      final List<String> tenants = tenants("MATCH (f:Fact) WHERE f.tenant = $tenant WITH collect(f) AS allowed "
          + "CALL db.index.vector.queryNodes('Fact[embedding]', $k, $q, {filter: allowed}) YIELD node, score "
          + "RETURN node.tenant AS tenant");
      assertThat(tenants).hasSize(K);
      assertThat(tenants).containsOnly("a");
    }

    @Test
    void filterAndWhereAreBothApplied() {
      // the filter names one record of tenant a and one of tenant b; the where keeps only the tenant a one
      final String ridA;
      final String ridB;
      try (final ResultSet rs = database.query("sql", "SELECT @rid AS rid FROM Fact WHERE tenant = 'a' LIMIT 1")) {
        ridA = rs.next().<Object>getProperty("rid").toString();
      }
      try (final ResultSet rs = database.query("sql", "SELECT @rid AS rid FROM Fact WHERE tenant = 'b' LIMIT 1")) {
        ridB = rs.next().<Object>getProperty("rid").toString();
      }
      final List<String> tenants = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher",
          "CALL db.index.vector.queryNodes('Fact[embedding]', $k, $q, {filter: $allowed, where: {tenant: $tenant}}) YIELD node, score "
              + "RETURN node.tenant AS tenant, node",
          Map.of("q", QUERY, "k", K, "tenant", "a", "allowed", List.of(ridA, ridB)))) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          tenants.add(row.getProperty("tenant"));
          assertThat(row.<Document>getProperty("node").getIdentity().toString()).isEqualTo(ridA);
        }
      }
      assertThat(tenants).containsExactly("a");
    }

    @Test
    void preFilterMatchingFewerThanKAnswersEveryMatch() {
      // k above the 100 records of tenant a: the search and its stale top-up answer every one of them and nothing else
      final List<String> tenants = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher",
          "CALL db.index.vector.queryNodes('Fact[embedding]', $k, $q, {where: {tenant: $tenant}}) YIELD node, score "
              + "RETURN node.tenant AS tenant", Map.of("q", QUERY, "k", 200, "tenant", "a"))) {
        while (rs.hasNext())
          tenants.add(rs.next().getProperty("tenant"));
      }
      assertThat(tenants).hasSize(100);
      assertThat(tenants).containsOnly("a");
    }

    @Test
    void preFilterAppliesToEverySubIndexOfAParentTypeSpec() {
      // a sub-type brings its own buckets, so 'Fact[embedding]' resolves several indexes: tenant b nearest in the sub-type
      // too, one tenant a record in it that the filter names and one the filter leaves out
      database.command("sql", "CREATE VERTEX TYPE SubFact EXTENDS Fact");
      final String[] subA = new String[2];
      database.transaction(() -> {
        for (int i = 0; i < 50; i++)
          database.newVertex("SubFact").set("tenant", "b", "embedding", new float[] { 1f, i * 0.00001f }).save();
        subA[0] = database.newVertex("SubFact").set("tenant", "a", "embedding", new float[] { 1f, 4f }).save().getIdentity().toString();
        subA[1] = database.newVertex("SubFact").set("tenant", "a", "embedding", new float[] { 1f, 4.1f }).save().getIdentity()
            .toString();
      });
      final List<String> allowed = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", "SELECT @rid AS rid FROM Fact WHERE @type = 'Fact'")) {
        while (rs.hasNext())
          allowed.add(rs.next().<Object>getProperty("rid").toString());
      }
      allowed.add(subA[0]);

      final List<String> rids = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher",
          "CALL db.index.vector.queryNodes('Fact[embedding]', $k, $q, {filter: $allowed, where: {tenant: $tenant}}) YIELD node, score "
              + "RETURN node", Map.of("q", QUERY, "k", K, "tenant", "a", "allowed", allowed))) {
        while (rs.hasNext()) {
          final Document node = rs.next().getProperty("node");
          assertThat(node.getString("tenant")).isEqualTo("a");
          rids.add(node.getIdentity().toString());
        }
      }
      assertThat(rids).hasSize(K);
      // the sub-type's allowed tenant a record is the nearest of them all, the one the filter left out is not answered
      assertThat(rids.getFirst()).isEqualTo(subA[0]);
      assertThat(rids).doesNotContain(subA[1]);
    }

    @Test
    void filterMatchingNothingAnswersNothing() {
      assertThat(tenants("CALL db.index.vector.queryNodes('Fact[embedding]', $k, $q, {filter: []}) YIELD node, score "
          + "RETURN node.tenant AS tenant")).isEmpty();
    }

    @Test
    void whereMatchingNothingAnswersNothing() {
      assertThat(tenants("CALL db.index.vector.queryNodes('Fact[embedding]', $k, $q, {where: {tenant: 'nobody'}}) YIELD node, score "
          + "RETURN node.tenant AS tenant")).isEmpty();
      assertThat(tenants("CALL db.index.vector.queryNodes('Fact[embedding]', $k, $q, {where: \"tenant = 'nobody'\"}) YIELD node, score "
          + "RETURN node.tenant AS tenant")).isEmpty();
    }

    @Test
    void emptyOrNullOptionsBehaveAsTheThreeArgumentForm() {
      assertThat(tenants("CALL db.index.vector.queryNodes('Fact[embedding]', $k, $q, {}) YIELD node, score "
          + "RETURN node.tenant AS tenant")).hasSize(K).containsOnly("b");
      assertThat(tenants("CALL db.index.vector.queryNodes('Fact[embedding]', $k, $q, null) YIELD node, score "
          + "RETURN node.tenant AS tenant")).hasSize(K).containsOnly("b");
    }

    @Test
    void unknownOptionIsRejectedByName() {
      assertThatThrownBy(() -> tenants("CALL db.index.vector.queryNodes('Fact[embedding]', $k, $q, {tennant: 'a'}) YIELD node, score "
          + "RETURN node.tenant AS tenant"))
          .isInstanceOf(CommandSQLParsingException.class)
          .hasMessageContaining("Unknown option 'tennant'");
    }

    @Test
    void optionsThatAreNotAMapAreRejected() {
      assertThatThrownBy(() -> tenants("CALL db.index.vector.queryNodes('Fact[embedding]', $k, $q, 'tenant = :tenant') YIELD node, score "
          + "RETURN node.tenant AS tenant"))
          .isInstanceOf(CommandSQLParsingException.class)
          .hasMessageContaining("options must be a map");
    }

    private List<String> tenants(final String cypher) {
      final List<String> tenants = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", cypher, PARAMS)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          tenants.add(row.getProperty("tenant"));
        }
      }
      return tenants;
    }
  }

  /**
   * Issue #11829: {@code db.index.vector.queryNodes} refused {@code efSearch} and {@code rerank}, the options
   * {@code vector.neighbors} takes for the same index, so an openCypher caller could not ask for the search breadth a SQL
   * caller can: its recall stayed at the default beam's. The fourth argument now takes both, and the procedure answers the
   * same nodes {@code vector.neighbors} answers with the same options. The {@code rerank} side is covered with the PRODUCT
   * and BINARY fixtures of {@code VectorRerankTest}.
   */
  @Nested
  @Tag("vector")
  class Issue11829VectorQueryNodesSearchOptions extends TestHelper {
    private static final int DIMENSIONS = 32;
    // Above LSMVectorIndex.EXACT_SCAN_MAX_VECTORS (5,000): an index that small completes the walk at the default beam with an exact
    // scan (issue #14272), so the default beam would answer the exact top k and leave the wider beam nothing to raise
    private static final int VECTORS    = 6000;
    private static final int QUERIES    = 10;
    private static final int K          = 50;
    private static final int EF_SEARCH  = 400;

    private static final String CYPHER         = "CALL db.index.vector.queryNodes('Doc[embedding]', $k, $q) YIELD node "
        + "RETURN node.vid AS vid";
    private static final String CYPHER_OPTIONS = "CALL db.index.vector.queryNodes('Doc[embedding]', $k, $q, $options) YIELD node "
        + "RETURN node.vid AS vid";
    private static final String SQL_OPTIONS    =
        "SELECT vid FROM (SELECT expand(`vector.neighbors`('Doc[embedding]', :q, :k, :options)))";

    private float[][] base;

    /**
     * A sparse graph (4 connections, a build beam of 20) over unclustered vectors: the default beam of k misses part of the
     * exact top k, which a wider beam recovers, as on the 20,000 128-dimension vectors of the issue.
     */
    @Override
    public void beginTest() {
      final Random random = new Random(11829L);
      base = randomVectors(random, VECTORS);
      database.command("sql", "CREATE DOCUMENT TYPE Doc");
      database.command("sql", "CREATE PROPERTY Doc.vid INTEGER");
      database.command("sql", "CREATE PROPERTY Doc.embedding ARRAY_OF_FLOATS");
      database.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA { dimensions: " + DIMENSIONS
          + ", similarity: 'EUCLIDEAN', maxConnections: 4, beamWidth: 20, addHierarchy: false }");
      database.transaction(() -> {
        for (int i = 0; i < base.length; i++)
          database.newDocument("Doc").set("vid", i, "embedding", base[i]).save();
      });
      indexOf().buildVectorGraphNow();
    }

    @Test
    void efSearchAnswersWhatVectorNeighborsAnswersWithTheSameBeam() {
      final LSMVectorIndex index = indexOf();
      final float[][] queries = randomVectors(new Random(118290L), QUERIES);
      for (final float[] query : queries) {
        final Map<String, Object> options = Map.of("efSearch", EF_SEARCH);
        final List<Integer> cypher = vids("opencypher", CYPHER_OPTIONS, query, options);
        assertThat(cypher).as("queryNodes {efSearch: %d}", EF_SEARCH)
            .containsExactlyElementsOf(vids("sql", SQL_OPTIONS, query, options));
        // and both are the index's own search with that beam
        final List<Integer> direct = new ArrayList<>();
        for (final Pair<RID, Float> neighbor : index.findNeighborsFromVector(query, K, EF_SEARCH, null))
          direct.add(database.lookupByRID(neighbor.getFirst(), true).asDocument().getInteger("vid"));
        assertThat(cypher).containsExactlyElementsOf(direct);
      }
    }

    @Test
    void efSearchRaisesTheRecallOfTheProcedure() {
      final float[][] queries = randomVectors(new Random(118291L), QUERIES);
      double recallDefault = 0;
      double recallWide = 0;
      for (final float[] query : queries) {
        final Set<Integer> truth = exactNearest(query);
        recallDefault += recall(truth, vids("opencypher", CYPHER, query, null));
        recallWide += recall(truth, vids("opencypher", CYPHER_OPTIONS, query, Map.of("efSearch", EF_SEARCH)));
      }
      recallDefault /= QUERIES;
      recallWide /= QUERIES;
      // The scenario must leave room for the beam to matter, or the comparison below proves nothing
      assertThat(recallDefault).as("recall of queryNodes at the default beam").isLessThan(0.99);
      assertThat(recallWide).as("recall of queryNodes {efSearch: %d}, against %.3f at the default beam", EF_SEARCH, recallDefault)
          .isGreaterThan(recallDefault);
    }

    @Test
    void efSearchCombinesWithThePreFilter() {
      final float[] query = randomVectors(new Random(118292L), 1)[0];
      final Map<String, Object> options = Map.of("efSearch", EF_SEARCH, "where", "vid < 2500");
      final List<Integer> cypher = vids("opencypher", CYPHER_OPTIONS, query, options);
      assertThat(cypher).hasSize(K).allMatch(vid -> vid < 2500);
      assertThat(cypher).containsExactlyElementsOf(vids("sql", SQL_OPTIONS, query, options));
    }

    @Test
    void aNonIntegerEfSearchIsRejectedByName() {
      assertThatThrownBy(() -> vids("opencypher", CYPHER_OPTIONS, base[0], Map.of("efSearch", "wide")))
          .isInstanceOf(CommandSQLParsingException.class)
          .hasMessageContaining("Option 'efSearch'").hasMessageContaining("must be an integer");
    }

    @Test
    void aNegativeRerankIsRejectedByName() {
      assertThatThrownBy(() -> vids("opencypher", CYPHER_OPTIONS, base[0], Map.of("rerank", -1)))
          .isInstanceOf(CommandSQLParsingException.class)
          .hasMessageContaining("rerank must be >= 0, got -1");
    }

    @Test
    void rerankOnAnUnquantizedIndexKeepsTheExactWalk() {
      final float[] query = base[7];
      assertThat(vids("opencypher", CYPHER_OPTIONS, query, Map.of("efSearch", EF_SEARCH, "rerank", 25)))
          .containsExactlyElementsOf(vids("opencypher", CYPHER_OPTIONS, query, Map.of("efSearch", EF_SEARCH)));
    }

    private List<Integer> vids(final String language, final String query, final float[] vector, final Map<String, Object> options) {
      final Map<String, Object> params = new LinkedHashMap<>();
      params.put("q", vector);
      params.put("k", K);
      if (options != null)
        params.put("options", options);
      final List<Integer> vids = new ArrayList<>();
      try (final ResultSet rs = database.query(language, query, params)) {
        while (rs.hasNext())
          vids.add(rs.next().<Integer>getProperty("vid"));
      }
      return vids;
    }

    private Set<Integer> exactNearest(final float[] query) {
      final Integer[] order = new Integer[base.length];
      final float[] distances = new float[base.length];
      for (int i = 0; i < base.length; i++) {
        order[i] = i;
        float sum = 0;
        for (int j = 0; j < DIMENSIONS; j++) {
          final float d = base[i][j] - query[j];
          sum += d * d;
        }
        distances[i] = sum;
      }
      Arrays.sort(order, (a, b) -> Float.compare(distances[a], distances[b]));
      final Set<Integer> truth = new HashSet<>();
      for (int i = 0; i < K; i++)
        truth.add(order[i]);
      return truth;
    }

    private static double recall(final Set<Integer> truth, final List<Integer> answer) {
      int hits = 0;
      for (final int vid : answer)
        if (truth.contains(vid))
          hits++;
      return (double) hits / K;
    }

    private LSMVectorIndex indexOf() {
      return (LSMVectorIndex) ((TypeIndex) database.getSchema().getIndexByName("Doc[embedding]")).getIndexesOnBuckets()[0];
    }

    private static float[][] randomVectors(final Random random, final int count) {
      final float[][] vectors = new float[count][DIMENSIONS];
      for (int i = 0; i < count; i++)
        for (int j = 0; j < DIMENSIONS; j++)
          vectors[i][j] = (float) random.nextGaussian();
      return vectors;
    }
  }

  /**
   * Issue #8097: {@code db.index.vector.queryNodes} resolves a vertex-identifier key by hand-building a
   * {@code SELECT}, and spliced the three schema names it needs - the index's type, its vector property and its
   * id property - into that text with no quoting at all.
   * <p>
   * All three names come from the index metadata rather than from the procedure's arguments, which is what makes
   * this narrower than the {@code merge.node} splice of #8072. It is not narrow enough to be safe: a type name is
   * a Cypher label and openCypher creates a type for whatever label the query spells, so
   * {@code CREATE (:`Person Node` ...)} yields {@code SELECT vec FROM Person Node WHERE id = ?}, which does not
   * parse. The same holds for any of the three names carrying a space, colliding with a SQL keyword, or starting
   * with a digit.
   * <p>
   * The key itself is bound as a parameter, so this was a broken query rather than an injection. Each test below
   * puts an unquotable name in exactly ONE of the three positions, so a fix that quotes only some of them cannot
   * pass the set.
   * <p>
   * The lookup has two entry points, not one. {@code vector.neighbors} is the ArcadeDB-native SQL function onto the
   * same by-id resolution and carried a byte-for-byte copy of the splice; the grep that establishes there is no third
   * is {@code grep -rn 'getIdPropertyName()' engine/src/main/java server/src/main/java}, which answers with the
   * declaration in {@code LSMVectorIndex} and exactly these two callers. Both are driven below, because fixing only
   * the Neo4j-compatible procedure is the same half-fix #7057 called out on this pair.
   */
  @Nested
  class VectorQueryNodesIdentifierQuoting extends TestHelper {
    private static final int DIMENSIONS = 8;
    private static final int NODES      = 12;

    @Override
    public void beginTest() {
      // 1. the TYPE name is unquotable; the two property names are ordinary.
      createVectorType("Person Node", "uuid", "embedding");
      // 2. the VECTOR PROPERTY name is unquotable; the type and id names are ordinary.
      createVectorType("SpacedVectorProperty", "uuid", "name embedding");
      // 3. the ID PROPERTY name is unquotable; the type and vector names are ordinary.
      createVectorType("SpacedIdProperty", "external id", "embedding");
      // 4. all three ordinary: the fix must not change the answer on the common case.
      createVectorType("Plain", "uuid", "embedding");
      // 5. a type name carrying the one character that is significant INSIDE a quoted identifier.
      createVectorType("Back`Tick", "uuid", "embedding");
    }

    // Regression: #8097
    /**
     * The shape the issue reports: an openCypher label carrying a space. Before the fix the generated text was
     * {@code SELECT embedding FROM Person Node WHERE uuid = ? LIMIT 1}, so the lookup threw rather than resolving
     * the key to that vertex's vector.
     */
    @Test
    void aVertexIdentifierKeyResolvesWhenTheTypeNameCarriesASpace() {
      assertNearestIsSelf("Person Node", "embedding", "uuid", "u3");
    }

    // Regression: #8097
    /** The indexed property lands in the {@code SELECT} list, and is spliced by the same statement. */
    @Test
    void aVertexIdentifierKeyResolvesWhenTheVectorPropertyNameCarriesASpace() {
      assertNearestIsSelf("SpacedVectorProperty", "name embedding", "uuid", "u3");
    }

    // Regression: #8097
    /** The id property lands in the {@code WHERE} clause, the third and last of the spliced names. */
    @Test
    void aVertexIdentifierKeyResolvesWhenTheIdPropertyNameCarriesASpace() {
      assertNearestIsSelf("SpacedIdProperty", "embedding", "external id", "u3");
    }

    // Regression: #8097
    /**
     * The regression guard. Quoting a name that never needed it must return exactly the answer the raw splice
     * returned, or the fix trades one broken lookup for another.
     */
    @Test
    void aVertexIdentifierKeyStillResolvesWhenEveryNameIsOrdinary() {
      assertNearestIsSelf("Plain", "embedding", "uuid", "u7");
    }

    // Regression: #8097
    /**
     * Wrapping in back-ticks is not on its own enough: inside a quoted identifier a back-tick is significant, and
     * {@code Identifier.quote} escapes it. Without that escaping the name {@code Back`Tick} would close its own
     * identifier and run the remainder into the statement - the #7858 defect - so this test is what makes the
     * escaping path an assertion of this class rather than something inherited from {@code Identifier}'s own tests.
     */
    @Test
    void aVertexIdentifierKeyResolvesWhenTheTypeNameCarriesABackTick() {
      assertNearestIsSelf("Back`Tick", "embedding", "uuid", "u3");
    }

    // Regression: #8097
    /** The same escaping, through the SQL entry point. */
    @Test
    void vectorNeighborsResolvesAVertexIdentifierKeyWhenTheTypeNameCarriesABackTick() {
      assertNeighborsNearestIsSelf("Back`Tick", "embedding", "uuid", "u3");
    }

    // Regression: #8097
    /**
     * {@code vector.neighbors} is the SQL entry point onto the same by-id resolution, reachable from SQL directly and
     * from Cypher as {@code CALL vector.neighbors(...)}. An unquotable type name broke it identically.
     */
    @Test
    void vectorNeighborsResolvesAVertexIdentifierKeyWhenTheTypeNameCarriesASpace() {
      assertNeighborsNearestIsSelf("Person Node", "embedding", "uuid", "u3");
    }

    // Regression: #8097
    /** The indexed property, in {@code vector.neighbors}'s copy of the {@code SELECT} list. */
    @Test
    void vectorNeighborsResolvesAVertexIdentifierKeyWhenTheVectorPropertyNameCarriesASpace() {
      assertNeighborsNearestIsSelf("SpacedVectorProperty", "name embedding", "uuid", "u3");
    }

    // Regression: #8097
    /** The id property, in {@code vector.neighbors}'s copy of the {@code WHERE} clause. */
    @Test
    void vectorNeighborsResolvesAVertexIdentifierKeyWhenTheIdPropertyNameCarriesASpace() {
      assertNeighborsNearestIsSelf("SpacedIdProperty", "embedding", "external id", "u3");
    }

    // Regression: #8097
    /** The regression guard on the SQL entry point: ordinary names must answer exactly as before. */
    @Test
    void vectorNeighborsStillResolvesAVertexIdentifierKeyWhenEveryNameIsOrdinary() {
      assertNeighborsNearestIsSelf("Plain", "embedding", "uuid", "u7");
    }

    /**
     * The {@code vector.neighbors} half of {@link #assertNearestIsSelf}. The function answers maps rather than
     * vertices, so the id is read out of the entry's own copy of the record's properties.
     */
    private void assertNeighborsNearestIsSelf(final String typeName, final String vectorProperty,
        final String idProperty, final String id) {
      final Map<String, Object> params = new HashMap<>();
      params.put("key", id);

      final List<String> ids = new ArrayList<>();
      try (final ResultSet rs = database.query("sql",
          "SELECT expand(vector.neighbors('" + typeName + "[" + vectorProperty + "]', :key, 3))", params)) {
        while (rs.hasNext())
          ids.add(rs.next().getProperty(idProperty));
      }

      assertThat(ids).as("vector.neighbors must resolve a vertex-identifier key on type '%s'", typeName).isNotEmpty();
      assertThat(ids.getFirst()).as("a vertex is its own nearest neighbour").isEqualTo(id);
    }

    /**
     * Asks for the nearest neighbours of the vertex identified by {@code id}, passing the identifier itself rather
     * than a vector - the branch that builds the {@code SELECT}. The vertex is its own nearest neighbour, so the
     * first row coming back as that same vertex proves the lookup resolved the key to its stored vector.
     */
    private void assertNearestIsSelf(final String typeName, final String vectorProperty, final String idProperty,
        final String id) {
      final Map<String, Object> params = new HashMap<>();
      params.put("k", 3);
      params.put("key", id);

      final List<String> ids = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher",
          "CALL db.index.vector.queryNodes('" + typeName + "[" + vectorProperty + "]', $k, $key) YIELD node AS n "
              + "RETURN n." + Identifier.quote(idProperty) + " AS id", params)) {
        while (rs.hasNext())
          ids.add(rs.next().getProperty("id"));
      }

      assertThat(ids).as("a vertex-identifier key on type '%s' must resolve to that vertex's vector", typeName)
          .isNotEmpty();
      assertThat(ids.getFirst()).as("a vertex is its own nearest neighbour").isEqualTo(id);
    }

    private void createVectorType(final String typeName, final String idProperty, final String vectorProperty) {
      database.transaction(() -> {
        final String type = Identifier.quote(typeName);
        database.command("sql", "CREATE VERTEX TYPE " + type);
        database.command("sql", "CREATE PROPERTY " + type + "." + Identifier.quote(idProperty) + " STRING");
        database.command("sql", "CREATE PROPERTY " + type + "." + Identifier.quote(vectorProperty) + " ARRAY_OF_FLOATS");
        database.command("sql", "CREATE INDEX ON " + type + " (" + Identifier.quote(idProperty) + ") UNIQUE");
        database.command("sql", "CREATE INDEX ON " + type + " (" + Identifier.quote(vectorProperty) + ") LSM_VECTOR "
            + "METADATA {dimensions: " + DIMENSIONS + ", similarity: 'COSINE', idPropertyName: '" + idProperty + "'}");
      });

      database.transaction(() -> {
        for (int i = 0; i < NODES; i++)
          database.newVertex(typeName).set(idProperty, "u" + i).set(vectorProperty, vector(i)).save();
      });
    }

    private static float[] vector(final int i) {
      final float[] v = new float[DIMENSIONS];
      v[i % DIMENSIONS] = 1.0f;
      v[(i + 1) % DIMENSIONS] = 0.1f + (i % 7) * 0.01f;
      v[(i + 2) % DIMENSIONS] = 0.05f + (i % 5) * 0.02f;
      return v;
    }
  }
}
