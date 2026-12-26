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
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.JsonSerializer;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code vector.neighbors} hands its rows on with the record unread (issue #10973), so a record that a commit deleted after the search
 * ranked it is found gone when the vector search service serializes it. The service answered that as "Invalid vector search or filter
 * expression: Record #x:y not found" (HTTP 400 on the route, INVALID_ARGUMENT on gRPC) and no row of the answer at all, where the
 * other stale hits (a record the lookup cannot load) are skipped.
 */
class VectorSearchGoneRecordTest extends TestHelper {

  private ResultInternal rowOf(final Document record) {
    final Map<String, Object> row = new HashMap<>();
    row.put("@rid", record.getIdentity());
    row.put("distance", 1.5f);
    row.put("record", record);
    return new ResultInternal(row);
  }

  private static JsonSerializer serializer() {
    return JsonSerializer.createJsonSerializer().setIncludeVertexEdges(false);
  }

  @Test
  void aRecordDeletedAfterTheSearchRankedItIsSkipped() {
    database.command("sql", "CREATE VERTEX TYPE Doc");
    final RID[] rid = new RID[2];
    database.transaction(() -> {
      rid[0] = database.newVertex("Doc").set("pid", 0).save().getIdentity();
      rid[1] = database.newVertex("Doc").set("pid", 1).save().getIdentity();
    });
    // what the search hands on: the record, not read yet
    final Document unreadGone = (Document) database.lookupByRID(rid[0], false);
    final Document unreadLive = (Document) database.lookupByRID(rid[1], false);
    // a commit of another client removes the first one before the rows are serialized
    database.transaction(() -> database.lookupByRID(rid[0], true).asVertex().delete());

    final JSONArray results = new JSONArray();
    VectorSearch.appendResult(database, rowOf(unreadGone), false, serializer(), results, null);
    VectorSearch.appendResult(database, rowOf(unreadLive), false, serializer(), results, null);

    assertThat(results.length()).isEqualTo(1);
    assertThat(results.getJSONObject(0).getString("rid")).isEqualTo(rid[1].toString());
    assertThat(results.getJSONObject(0).getJSONObject("properties").getInt("pid")).isEqualTo(1);
    assertThat(results.getJSONObject(0).getDouble("distance")).isEqualTo(1.5);
  }

  /**
   * The same race with the rows {@code vector.neighbors} really hands on, run through the query the service builds: the rows are taken
   * before the commit that deletes a ranked record, and serialized after it.
   */
  @Test
  void aRankedRecordOfTheRealQueryDeletedBeforeItsRowIsSerializedIsSkipped() {
    database.command("sql", "CREATE VERTEX TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.v ARRAY_OF_FLOATS");
    database.command("sql", "CREATE INDEX ON Doc (v) LSM_VECTOR METADATA { dimensions: 4, similarity: 'EUCLIDEAN' }");
    database.transaction(() -> {
      for (int i = 0; i < 5; i++)
        database.newVertex("Doc").set("pid", i).set("v", new float[] { i, 1f, 0f, 0f }).save();
    });

    final int k = 5;
    final JSONObject args = new JSONObject().put("indexName", "Doc[v]").put("queryVector", new JSONArray(List.of(0.0, 1.0, 0.0, 0.0))).put("k", k);
    final VectorLeg.VectorLegQuery leg = VectorLeg.build(database, args, "indexName", k);

    final List<Result> rows = new ArrayList<>();
    try (final ResultSet resultSet = database.query("sql", leg.sql(), leg.parameters())) {
      while (resultSet.hasNext())
        rows.add(resultSet.next());
    }
    assertThat(rows).hasSize(k);

    // a commit of another client removes the record of the row ranked third while its row is not serialized yet
    final RID gone = VectorLeg.toRID(rows.get(2).getProperty("@rid"));
    database.transaction(() -> database.lookupByRID(gone, true).asVertex().delete());

    final JSONArray results = new JSONArray();
    for (final Result row : rows)
      VectorSearch.appendResult(database, row, false, serializer(), results, null);

    assertThat(results.length()).isEqualTo(k - 1);
    for (int i = 0; i < results.length(); i++)
      assertThat(results.getJSONObject(i).getString("rid")).isNotEqualTo(gone.toString());
  }

  /**
   * Issue #14881: the record ranked first is deleted, and an insert takes its RID, before its row is serialized. The service answered
   * the inserted record's properties under the distance of the one ranked; it skips the row as a stale hit.
   */
  @Test
  void aRankedRecordWhoseRidAnInsertTookBeforeItsRowIsSerializedIsSkipped() {
    database.command("sql", "CREATE VERTEX TYPE Doc BUCKETS 1");
    database.command("sql", "CREATE PROPERTY Doc.v ARRAY_OF_FLOATS");
    database.command("sql", "CREATE INDEX ON Doc (v) LSM_VECTOR METADATA { dimensions: 4, similarity: 'EUCLIDEAN' }");
    database.transaction(() -> {
      for (int i = 0; i < 5; i++)
        database.newVertex("Doc").set("pid", i).set("v", new float[] { i, 1f, 0f, 0f }).save();
    });

    final int k = 5;
    // the query is the vector of the record created last, so the nearest row is of the slot the next insert takes
    final JSONObject args = new JSONObject().put("indexName", "Doc[v]").put("queryVector", new JSONArray(List.of(4.0, 1.0, 0.0, 0.0))).put("k", k);
    final VectorLeg.VectorLegQuery leg = VectorLeg.build(database, args, "indexName", k);

    final List<Result> rows = new ArrayList<>();
    try (final ResultSet resultSet = database.query("sql", leg.sql(), leg.parameters())) {
      while (resultSet.hasNext())
        rows.add(resultSet.next());
    }
    assertThat(rows).hasSize(k);

    final RID ranked = VectorLeg.toRID(rows.getFirst().getProperty("@rid"));
    database.transaction(() -> database.lookupByRID(ranked, true).asVertex().delete());
    final RID[] taken = new RID[1];
    database.transaction(() -> taken[0] = database.newVertex("Doc").set("pid", 99).set("v", new float[] { 100f, 0f, 0f, 0f }).save().getIdentity());
    // self-check: the insert took the RID of the record the search ranked
    assertThat(taken[0]).isEqualTo(ranked);

    final JSONArray results = new JSONArray();
    for (final Result row : rows)
      VectorSearch.appendResult(database, row, false, serializer(), results, null);

    assertThat(results.length()).isEqualTo(k - 1);
    for (int i = 0; i < results.length(); i++) {
      assertThat(results.getJSONObject(i).getString("rid")).isNotEqualTo(ranked.toString());
      assertThat(results.getJSONObject(i).getJSONObject("properties").getInt("pid")).isNotEqualTo(99);
    }
  }

  /**
   * Issue #14881: the same, with the row copied property by property after the replacement, as a projection copies it. The copy
   * carried no {@code record} key, and the service looked the RID up and answered the inserted record under the ranked distance.
   */
  @Test
  void aCopyOfTheRowOfARankedRecordWhoseRidAnInsertTookIsSkipped() {
    database.command("sql", "CREATE VERTEX TYPE Doc BUCKETS 1");
    database.command("sql", "CREATE PROPERTY Doc.v ARRAY_OF_FLOATS");
    database.command("sql", "CREATE INDEX ON Doc (v) LSM_VECTOR METADATA { dimensions: 4, similarity: 'EUCLIDEAN' }");
    database.transaction(() -> {
      for (int i = 0; i < 5; i++)
        database.newVertex("Doc").set("pid", i).set("v", new float[] { i, 1f, 0f, 0f }).save();
    });

    final int k = 5;
    final JSONObject args = new JSONObject().put("indexName", "Doc[v]").put("queryVector", new JSONArray(List.of(4.0, 1.0, 0.0, 0.0))).put("k", k);
    final VectorLeg.VectorLegQuery leg = VectorLeg.build(database, args, "indexName", k);

    final List<Result> rows = new ArrayList<>();
    try (final ResultSet resultSet = database.query("sql", leg.sql(), leg.parameters())) {
      while (resultSet.hasNext())
        rows.add(resultSet.next());
    }
    assertThat(rows).hasSize(k);

    final RID ranked = VectorLeg.toRID(rows.getFirst().getProperty("@rid"));
    database.transaction(() -> database.lookupByRID(ranked, true).asVertex().delete());
    final RID[] taken = new RID[1];
    database.transaction(() -> taken[0] = database.newVertex("Doc").set("pid", 99).set("v", new float[] { 100f, 0f, 0f, 0f }).save().getIdentity());
    assertThat(taken[0]).isEqualTo(ranked);

    final JSONArray results = new JSONArray();
    for (final Result row : rows) {
      final ResultInternal copy = new ResultInternal(database);
      for (final String name : row.getPropertyNames())
        copy.setProperty(name, row.getProperty(name));
      VectorSearch.appendResult(database, copy, false, serializer(), results, null);
    }

    assertThat(results.length()).isEqualTo(k - 1);
    for (int i = 0; i < results.length(); i++)
      assertThat(results.getJSONObject(i).getString("rid")).isNotEqualTo(ranked.toString());
  }
}
