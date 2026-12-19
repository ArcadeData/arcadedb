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
package com.arcadedb.query.search;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.RID;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The opt-in {@code scope} of a hybrid search: the records a traversal from an account reaches are the only candidates of every leg.
 * <p>
 * The fixture is the failure the scope exists for. Two other accounts own the chunks closest to the query, so a search that takes the
 * global top two and then filters to the account has nothing left, while the account's own two chunks are third and fourth overall.
 */
class HybridSearchScopeTest extends TestHelper {
  private static final int K = 2;

  private final Set<RID> northstarChunks = new HashSet<>();
  private final Set<RID> otherChunks     = new HashSet<>();
  private       RID      northstarFirst;
  private       RID      northstarSecond;
  private       RID      atlasFirst;

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE Account");
    database.command("sql", "CREATE PROPERTY Account.name STRING");
    database.command("sql", "CREATE INDEX ON Account (name) UNIQUE");
    database.command("sql", "CREATE VERTEX TYPE Policy");
    database.command("sql", "CREATE PROPERTY Policy.title STRING");
    database.command("sql", "CREATE VERTEX TYPE Chunk");
    database.command("sql", "CREATE PROPERTY Chunk.text STRING");
    database.command("sql", "CREATE PROPERTY Chunk.v ARRAY_OF_FLOATS");
    database.command("sql", "CREATE INDEX ON Chunk (v) LSM_VECTOR METADATA {dimensions: 2, similarity: 'COSINE'}");
    database.command("sql", "CREATE INDEX ON Chunk (text) FULL_TEXT");
    database.command("sql", "CREATE EDGE TYPE HAS_POLICY");
    database.command("sql", "CREATE EDGE TYPE HAS_CHUNK");
    database.command("sql", "CREATE EDGE TYPE NEXT");

    database.transaction(() -> {
      // Atlas and Birch hold the two chunks nearest the query vector [1, 0]; Northstar's are further away
      atlasFirst = account("Atlas", "Atlas returns policy", new float[][] { { 1f, 0.01f }, { 1f, 0.02f } },
          new String[] { "returns accepted within 90 days", "returns refunded within 60 days" }, otherChunks).get(0);
      account("Birch", "Birch returns policy", new float[][] { { 1f, 0.03f }, { 1f, 0.04f } },
          new String[] { "returns accepted within 45 days", "returns refunded within 14 days" }, otherChunks);

      final List<RID> chunks = account("Northstar", "Northstar returns policy", new float[][] { { 0.8f, 0.6f }, { 0.6f, 0.8f } },
          new String[] { "returns accepted within 30 days", "returns refunded within 5 days" }, northstarChunks);
      northstarFirst = chunks.get(0);
      northstarSecond = chunks.get(1);
      // inside the scope, and a way out of it
      database.lookupByRID(northstarFirst, true).asVertex().modify().newEdge("NEXT", database.lookupByRID(northstarSecond, true));
      database.lookupByRID(northstarSecond, true).asVertex().modify().newEdge("NEXT", database.lookupByRID(atlasFirst, true));

      account("Empty", null, null, null, new HashSet<>());
    });
  }

  @AfterEach
  void unbind() {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
  }

  /** The precondition the scope is for: without it the account has nothing in the top two. */
  @Test
  void withoutAScopeTheOtherAccountsFillTheTopTwo() {
    final Set<RID> hits = ridsOf(HybridSearch.search(database, args()));

    assertThat(hits).hasSize(K);
    assertThat(hits).doesNotContainAnyElementsOf(northstarChunks);
  }

  @Test
  void filteringTheGlobalTopTwoAfterwardsLeavesNothing() {
    final Set<RID> hits = ridsOf(HybridSearch.search(database, args()));
    hits.retainAll(northstarChunks);

    assertThat(hits).isEmpty();
  }

  @Test
  void scopingFirstRanksOnlyTheAccountsOwnChunks() {
    final JSONObject response = HybridSearch.search(database, args().put("scope", northstarScope()));

    assertThat(ridsOf(response)).containsExactlyInAnyOrder(northstarFirst, northstarSecond);
    assertThat(response.getJSONObject("scope").getInt("count")).isEqualTo(2);
    assertThat(response.getJSONObject("legs").getJSONObject("vector").getInt("count")).isEqualTo(2);
  }

  @Test
  void theScopeAlsoBindsTheFullTextLeg() {
    // "returns" matches every chunk of every account, and the full-text ranking alone would prefer the shortest ones
    final JSONObject response = HybridSearch.search(database, args()
        .put("fulltextIndexName", "Chunk[text]").put("fulltextQuery", "returns").put("scope", northstarScope()));

    assertThat(response.getJSONObject("legs").getJSONObject("fulltext").getInt("count")).isEqualTo(2);
    assertThat(ridsOf(response)).containsExactlyInAnyOrder(northstarFirst, northstarSecond);
    final JSONArray results = response.getJSONArray("results");
    for (int i = 0; i < results.length(); i++)
      assertThat(results.getJSONObject(i).getJSONArray("sources").toList()).contains("vector", "fulltext");
  }

  @Test
  void theFullTextLegAloneFindsNothingOutsideTheScope() {
    // "ninety" appears in no Northstar chunk, only in the Atlas chunk the account does not own
    database.transaction(() -> database.lookupByRID(atlasFirst, true).asVertex().modify().set("text", "ninety days").save());

    final JSONObject response = HybridSearch.search(database, args()
        .put("fulltextIndexName", "Chunk[text]").put("fulltextQuery", "ninety").put("scope", northstarScope()));

    assertThat(response.getJSONObject("legs").getJSONObject("fulltext").getInt("count")).isZero();
    assertThat(ridsOf(response)).doesNotContain(atlasFirst);
  }

  @Test
  void anAccountWithNothingBehindItReturnsNoHits() {
    final JSONObject response = HybridSearch.search(database, args().put("scope", scope("Empty")));

    assertThat(response.getInt("count")).isZero();
    assertThat(response.getJSONArray("results").length()).isZero();
    assertThat(response.getJSONObject("scope").getInt("count")).isZero();
  }

  @Test
  void anAccountThatDoesNotExistReturnsNoHitsNotTheUnscopedAnswer() {
    final JSONObject response = HybridSearch.search(database, args().put("scope", scope("Nobody")));

    assertThat(response.getInt("count")).isZero();
  }

  @Test
  void aScopeStartedFromARidIsTheSameAsOneStartedFromItsKey() {
    final RID northstar = database.lookupByKey("Account", "name", "Northstar").next().getIdentity();
    final JSONObject byRid = new JSONObject().put("from", new JSONObject().put("rid", northstar.toString()))
        .put("path", northstarScope().getJSONArray("path"));

    assertThat(ridsOf(HybridSearch.search(database, args().put("scope", byRid))))
        .containsExactlyInAnyOrder(northstarFirst, northstarSecond);
  }

  @Test
  void aScopeThatReachesMoreThanItsBudgetIsRefusedNotNarrowed() {
    final JSONObject scope = northstarScope().put("maxRecords", 1);

    assertThatThrownBy(() -> HybridSearch.search(database, args().put("scope", scope)))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("maxRecords").hasMessageContaining("never cut short");
  }

  @Test
  void theExpansionStaysInsideTheScope() {
    final JSONObject response = HybridSearch.search(database, args().put("k", 10)
        .put("scope", northstarScope())
        .put("fulltextIndexName", "Chunk[text]").put("fulltextQuery", "accepted")
        .put("expand", new JSONObject().put("edgeTypes", new JSONArray().put("NEXT")).put("maxDepth", 2)));

    // the second Northstar chunk links on to an Atlas chunk, which is not in the scope
    assertThat(ridsOf(response)).doesNotContain(atlasFirst);
    final JSONArray results = response.getJSONArray("results");
    for (int i = 0; i < results.length(); i++) {
      final JSONObject hit = results.getJSONObject(i);
      assertThat(northstarChunks).contains(database.newRID(hit.getString("rid")));
      if (hit.has("path"))
        for (final Object step : hit.getJSONArray("path").toList())
          assertThat(northstarChunks).contains(database.newRID(step.toString()));
    }
  }

  @Test
  void aTypeTheCallerCannotReadEmptiesTheScope() {
    assertThat(ridsOf(HybridSearch.search(database, args().put("scope", northstarScope())))).hasSize(K);

    bindUserDenying("Policy");

    final JSONObject response = HybridSearch.search(database, args().put("scope", northstarScope()));
    assertThat(response.getInt("count")).isZero();
    assertThat(response.getJSONObject("scope").getInt("count")).isZero();
  }

  /** Both indexes are on Chunk; a record of its subtype is in the scope and is not a reason to call the two indexes different types. */
  @Test
  void aChunkTypeWithASubTypeIsStillOneTypeForBothLegs() {
    database.command("sql", "CREATE VERTEX TYPE SubChunk EXTENDS Chunk");
    final RID[] sub = new RID[1];
    database.transaction(() -> {
      final RID policy = database.query("sql", "SELECT @rid AS rid FROM Policy WHERE title = 'Northstar returns policy'").next()
          .getProperty("rid");
      final MutableVertex chunk = database.newVertex("SubChunk").set("text", "returns accepted with a receipt").set("v", new float[] { 0.7f, 0.7f })
          .save();
      database.lookupByRID(policy, true).asVertex().modify().newEdge("HAS_CHUNK", chunk);
      sub[0] = chunk.getIdentity();
    });

    final JSONObject response = HybridSearch.search(database, args().put("k", 10)
        .put("fulltextIndexName", "Chunk[text]").put("fulltextQuery", "receipt").put("scope", northstarScope()));

    assertThat(response.getJSONObject("scope").getInt("count")).isEqualTo(3);
    assertThat(ridsOf(response)).contains(sub[0]);
    assertThat(response.getJSONObject("legs").getJSONObject("fulltext").getInt("count")).isEqualTo(1);
  }

  @Test
  void theFullTextIndexMustBeOnTheSameTypeAsTheVectorIndex() {
    database.command("sql", "CREATE INDEX ON Policy (title) FULL_TEXT");

    assertThatThrownBy(() -> HybridSearch.search(database, args()
        .put("fulltextIndexName", "Policy[title]").put("fulltextQuery", "returns").put("scope", northstarScope())))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("same type");
  }

  @Test
  void aMalformedScopeIsRefusedAsAnArgumentFault() {
    final JSONObject good = northstarScope();
    final List<JSONObject> bad = new ArrayList<>();
    bad.add(new JSONObject().put("path", good.getJSONArray("path")));
    bad.add(new JSONObject().put("from", good.getJSONObject("from")));
    bad.add(new JSONObject().put("from", good.getJSONObject("from")).put("path", new JSONArray()));
    bad.add(new JSONObject().put("from", new JSONObject().put("rid", "#1:0").put("type", "Account").put("key", new JSONObject()))
        .put("path", good.getJSONArray("path")));
    bad.add(new JSONObject().put("from", good.getJSONObject("from"))
        .put("path", new JSONArray().put(new JSONObject().put("edgeType", "HAS_POLICY").put("direction", "sideways"))));
    bad.add(new JSONObject().put("from", good.getJSONObject("from"))
        .put("path", new JSONArray().put(new JSONObject().put("direction", "out"))));
    bad.add(new JSONObject().put("from", good.getJSONObject("from")).put("path", good.getJSONArray("path"))
        .put("maxRecords", SearchScope.MAX_RECORDS + 1));
    for (final JSONObject scope : bad)
      assertThatThrownBy(() -> HybridSearch.validateArguments(args().put("scope", scope))).as(scope.toString())
          .isInstanceOf(IllegalArgumentException.class);

    assertThatThrownBy(() -> HybridSearch.validateArguments(args().put("scope", "Northstar")))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("'scope' must be an object");
  }

  @Test
  void aPathLongerThanTheCapIsRefused() {
    final JSONArray path = new JSONArray();
    for (int i = 0; i <= SearchScope.MAX_STEPS; i++)
      path.put(new JSONObject().put("edgeType", "NEXT"));

    assertThatThrownBy(() -> HybridSearch.validateArguments(args().put("scope",
        new JSONObject().put("from", new JSONObject().put("rid", "#1:0")).put("path", path))))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(String.valueOf(SearchScope.MAX_STEPS));
  }

  @Test
  void anEdgeTypeThatDoesNotExistIsRefusedNotAnEmptyScope() {
    final JSONObject scope = new JSONObject().put("from", new JSONObject().put("type", "Account")
            .put("key", new JSONObject().put("name", "Northstar")))
        .put("path", new JSONArray().put(new JSONObject().put("edgeType", "HAS_POLICY_TYPO")));

    assertThatThrownBy(() -> HybridSearch.search(database, args().put("scope", scope)))
        .isInstanceOf(RuntimeException.class).hasMessageContaining("HAS_POLICY_TYPO");
  }

  @Test
  void aStartKeyWithoutAnIndexIsRefused() {
    final JSONObject scope = new JSONObject().put("from", new JSONObject().put("type", "Policy")
            .put("key", new JSONObject().put("title", "Northstar returns policy")))
        .put("path", new JSONArray().put(new JSONObject().put("edgeType", "HAS_CHUNK")));

    assertThatThrownBy(() -> HybridSearch.search(database, args().put("scope", scope)))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("index");
  }

  private static JSONObject northstarScope() {
    return scope("Northstar");
  }

  private static JSONObject scope(final String account) {
    return new JSONObject()
        .put("from", new JSONObject().put("type", "Account").put("key", new JSONObject().put("name", account)))
        .put("path", new JSONArray()
            .put(new JSONObject().put("edgeType", "HAS_POLICY").put("direction", "out"))
            .put(new JSONObject().put("edgeType", "HAS_CHUNK").put("direction", "out")));
  }

  private static JSONObject args() {
    return new JSONObject()
        .put("vectorIndexName", "Chunk[v]")
        .put("queryVector", new JSONArray().put(1f).put(0f))
        .put("k", K);
  }

  private Set<RID> ridsOf(final JSONObject response) {
    final Set<RID> rids = new HashSet<>();
    final JSONArray results = response.getJSONArray("results");
    for (int i = 0; i < results.length(); i++)
      rids.add(database.newRID(results.getJSONObject(i).getString("rid")));
    return rids;
  }

  /** One account owning one policy that owns the chunks, as {@code Account -HAS_POLICY-> Policy -HAS_CHUNK-> Chunk}. */
  private List<RID> account(final String name, final String policyTitle, final float[][] vectors, final String[] texts,
      final Set<RID> chunkSink) {
    final MutableVertex account = database.newVertex("Account").set("name", name).save();
    final List<RID> chunks = new ArrayList<>();
    if (policyTitle == null)
      return chunks;
    final MutableVertex policy = database.newVertex("Policy").set("title", policyTitle).save();
    account.newEdge("HAS_POLICY", policy);
    for (int i = 0; i < vectors.length; i++) {
      final MutableVertex chunk = database.newVertex("Chunk").set("text", texts[i]).set("v", vectors[i]).save();
      policy.newEdge("HAS_CHUNK", chunk);
      chunks.add(chunk.getIdentity());
      chunkSink.add(chunk.getIdentity());
    }
    return chunks;
  }

  private void bindUserDenying(final String deniedType) {
    final Set<Integer> deniedBucketIds = new HashSet<>(database.getSchema().getType(deniedType).getBucketIds(false));
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(new SecurityDatabaseUser() {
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
        return !deniedBucketIds.contains(fileId);
      }

      @Override
      public boolean requestAccessOnType(final String typeName, final ACCESS access) {
        return !deniedType.equals(typeName);
      }

      @Override
      public long getResultSetLimit() {
        return -1;
      }

      @Override
      public long getReadTimeout() {
        return -1;
      }
    });
  }
}
