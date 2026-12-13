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
package com.arcadedb.engine;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.graph.MutableVertex;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code CHECK DATABASE TYPE|BUCKET ... COMPRESS} compresses the buckets of its scope only. It used to rewrite every bucket of the
 * database (found while analyzing issue #13792). A compressed page is written again, so its version tells which buckets were touched.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CheckDatabaseCompressScopeTest extends TestHelper {
  private static final int HUB_EDGES = 500;

  @Override
  protected void beginTest() {
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 64);
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_STRIPES, 2);

    database.command("sql", "CREATE VERTEX TYPE A BUCKETS 1");
    database.command("sql", "CREATE PROPERTY A.blob STRING (EXTERNAL true)");
    database.command("sql", "CREATE VERTEX TYPE B BUCKETS 1");
    database.command("sql", "CREATE EDGE TYPE E BUCKETS 1");

    database.transaction(() -> {
      final MutableVertex hub = database.newVertex("A").set("blob", "hub").save();
      final MutableVertex other = database.newVertex("B").save();
      other.newEdge("E", hub);
      for (int i = 0; i < HUB_EDGES; i++)
        hub.newEdge("E", other);
    });
  }

  @Test
  void typeScopeCompressesEverythingHoldingTheTypeAndNothingElse() throws IOException {
    final Set<String> compressed = compressedBuckets("CHECK DATABASE TYPE A COMPRESS");

    assertThat(compressed).contains("A_0", "A_0_ext", "A_0_out_edges", "A_0_in_edges");
    // The stripe pool of the super-node holds the type's edge chunks too
    assertThat(compressed).anyMatch(name -> name.startsWith("A_sn_stripe_"));
    assertThat(compressed).allMatch(name -> name.equals("A_0") || name.startsWith("A_0_") || name.startsWith("A_sn_stripe_"));
  }

  @Test
  void typeScopeOfAnEdgeTypeCompressesItsBucketsOnly() throws IOException {
    assertThat(compressedBuckets("CHECK DATABASE TYPE E COMPRESS")).containsExactly("E_0");
  }

  @Test
  void bucketScopeCompressesTheNamedBucketsOnly() throws IOException {
    assertThat(compressedBuckets("CHECK DATABASE BUCKET B_0 COMPRESS")).containsExactly("B_0");
  }

  @Test
  void typeAndBucketScopesIntersect() throws IOException {
    assertThat(compressedBuckets("CHECK DATABASE TYPE A BUCKET A_0_out_edges COMPRESS")).containsExactly("A_0_out_edges");
    assertThat(compressedBuckets("CHECK DATABASE TYPE A BUCKET B_0 COMPRESS")).isEmpty();
  }

  @Test
  void noScopeCompressesTheWholeDatabase() throws IOException {
    assertThat(compressedBuckets("CHECK DATABASE COMPRESS")).contains("A_0", "A_0_ext", "A_0_out_edges", "B_0", "B_0_in_edges",
        "E_0");
  }

  private Set<String> compressedBuckets(final String command) throws IOException {
    final Map<String, Integer> before = firstPageVersions();
    database.command("sql", command).close();

    final Set<String> changed = new LinkedHashSet<>();
    for (final Map.Entry<String, Integer> entry : firstPageVersions().entrySet())
      if (!entry.getValue().equals(before.get(entry.getKey())))
        changed.add(entry.getKey());
    return changed;
  }

  private Map<String, Integer> firstPageVersions() throws IOException {
    final DatabaseInternal db = (DatabaseInternal) database;
    final Map<String, Integer> versions = new HashMap<>();
    for (final Bucket bucket : database.getSchema().getBuckets()) {
      final LocalBucket local = (LocalBucket) bucket;
      if (local.getTotalPages() > 0)
        versions.put(local.getName(),
            db.getPageManager().getMostRecentVersionOfPage(new PageId(db, local.getFileId(), 0), local.getPageSize()));
    }
    return versions;
  }
}
