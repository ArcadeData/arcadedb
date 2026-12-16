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
package com.arcadedb.graph.olap;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The engine recycles the record id of a deleted edge for the next edge a type creates. A scan that read the new edge at that id,
 * and the deletion of the older edge that held it, both reach {@link BuildWatch#account}: the deletion is answered "the scan did not
 * see this edge" (it read another one at that id), and it must not forget what the scan did read there. It did, so the addition of the
 * new edge was no longer recognised as read, was merged on top of a base that already held it, and the view counted it twice
 * until the next rebuild.
 */
class BuildWatchRecycledRidTest extends TestHelper {
  private RID a;
  private RID b;
  private RID c;

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE P");
    database.command("sql", "CREATE EDGE TYPE K");
    database.transaction(() -> {
      a = database.newVertex("P").save().getIdentity();
      b = database.newVertex("P").save().getIdentity();
      c = database.newVertex("P").save().getIdentity();
    });
  }

  @Test
  void theDeletionOfAnOlderEdgeKeepsTheEdgeTheScanReadInItsRecycledRid() {
    final RID older = newEdge(b);
    final BuildWatch watch = new BuildWatch(1_000);
    watch.watchSource(a);

    // Committed before the scan: the older edge goes, the next edge takes its record id
    deleteEdge(older);
    final RID newer = newEdge(c);
    assertThat(newer).as("the engine recycles the id of the deleted edge").isEqualTo(older);

    final CSRBuilder builder = new CSRBuilder(database);
    builder.setScanObserver(watch);
    final CSRBuilder.CSRResult result = builder.build(new String[] { "P" }, new String[] { "K" });
    watch.close();
    watch.bindTo(result.getCsrPerType());

    final int source = result.getMapping().getGlobalId(a);
    assertThat(result.getCsrPerType().get("K").forwardEdgeCount(source, result.getMapping().getGlobalId(c))).as("the scan read the newer edge")
        .isEqualTo(1);

    // delivered in commit order, as the view merges them
    DeltaOverlay overlay = new DeltaOverlay(result.getMapping().size());
    for (final TxDelta delta : List.of(deleted(older, b), added(newer, c))) {
      watch.account(delta);
      overlay = overlay.merge(delta, result.getMapping(), result.getCsrPerType(), watch);
    }

    assertThat(overlay.getAddedOutNeighbors(source, "K")).as("the scan holds the newer edge already").isEmpty();
    assertThat(1 + overlay.getDeltaEdgeCount()).isEqualTo(liveEdges()).isEqualTo(1);
  }

  /**
   * The id recycled for an edge between the same two vertices: (id, target) cannot tell the two edges apart, so the deletion is
   * answered "the scan saw it" and removes the base copy, and the addition is answered "not read" and lands in the overlay. The pair
   * still nets out to the one live edge.
   */
  @Test
  void anIdRecycledForAnEdgeToTheSameTargetStillCountsOnce() {
    final RID older = newEdge(b);
    final BuildWatch watch = new BuildWatch(1_000);
    watch.watchSource(a);

    deleteEdge(older);
    final RID newer = newEdge(b);
    assertThat(newer).as("the engine recycles the id of the deleted edge").isEqualTo(older);

    final CSRBuilder builder = new CSRBuilder(database);
    builder.setScanObserver(watch);
    final CSRBuilder.CSRResult result = builder.build(new String[] { "P" }, new String[] { "K" });
    watch.close();
    watch.bindTo(result.getCsrPerType());

    final int source = result.getMapping().getGlobalId(a);
    assertThat(result.getCsrPerType().get("K").forwardEdgeCount(source, result.getMapping().getGlobalId(b))).as("the scan read the newer edge")
        .isEqualTo(1);

    DeltaOverlay overlay = new DeltaOverlay(result.getMapping().size());
    for (final TxDelta delta : List.of(deleted(older, b), added(newer, b))) {
      watch.account(delta);
      overlay = overlay.merge(delta, result.getMapping(), result.getCsrPerType(), watch);
    }

    assertThat(1 + overlay.getDeltaEdgeCount()).isEqualTo(liveEdges()).isEqualTo(1);
  }

  private RID newEdge(final RID target) {
    final RID[] rid = new RID[1];
    database.transaction(() -> {
      final MutableVertex source = a.asVertex().modify();
      rid[0] = source.newEdge("K", target).getIdentity();
    });
    return rid[0];
  }

  private void deleteEdge(final RID edge) {
    database.transaction(() -> edge.asEdge().delete());
  }

  private long liveEdges() {
    return a.asVertex().countEdges(Vertex.DIRECTION.OUT, "K");
  }

  private TxDelta added(final RID edge, final RID target) {
    final TxDelta delta = new TxDelta();
    delta.addedEdges.add(new TxDelta.EdgeDelta("K", a, target, edge));
    return delta;
  }

  private TxDelta deleted(final RID edge, final RID target) {
    final TxDelta delta = new TxDelta();
    delta.deletedEdges.add(new TxDelta.EdgeDelta("K", a, target, edge));
    return delta;
  }
}
