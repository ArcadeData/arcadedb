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
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.serializer.JsonSerializer;
import com.arcadedb.serializer.json.JSONArray;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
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
    VectorSearch.appendResult(database, rowOf(unreadGone), false, serializer(), results);
    VectorSearch.appendResult(database, rowOf(unreadLive), false, serializer(), results);

    assertThat(results.length()).isEqualTo(1);
    assertThat(results.getJSONObject(0).getString("rid")).isEqualTo(rid[1].toString());
    assertThat(results.getJSONObject(0).getJSONObject("properties").getInt("pid")).isEqualTo(1);
    assertThat(results.getJSONObject(0).getDouble("distance")).isEqualTo(1.5);
  }
}
