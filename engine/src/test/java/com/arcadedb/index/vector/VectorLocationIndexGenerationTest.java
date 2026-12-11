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
package com.arcadedb.index.vector;

import com.arcadedb.database.RID;
import org.junit.jupiter.api.Test;

import java.lang.ref.WeakReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15392: a search result remembers the generation of the location index its vector id was read from, and follows the id
 * through the generations published since. What it holds must lead to the later generations without keeping any replaced
 * location index, nor the current one, alive: a caller is free to keep a result for as long as it likes.
 */
class VectorLocationIndexGenerationTest {

  @Test
  void anIdIsFollowedThroughARebuildAndACompaction() {
    final VectorLocationIndex first = new VectorLocationIndex();
    final VectorLocationIndex rebuilt = new VectorLocationIndex();
    final VectorLocationIndex compacted = new VectorLocationIndex();

    assertThat(first.generation().succession()).as("the current generation has no successor").isNull();

    // a rebuild keeps the ids, a compaction renumbers the ones it keeps to their position
    first.replacedBy(rebuilt, null);
    rebuilt.replacedBy(compacted, new int[] { 2, 5, 9 });

    final VectorLocationIndex.Succession toRebuilt = first.generation().succession();
    assertThat(toRebuilt.successor()).isSameAs(rebuilt.generation());
    assertThat(toRebuilt.idOf(5)).isEqualTo(5);

    final VectorLocationIndex.Succession toCompacted = toRebuilt.successor().succession();
    assertThat(toCompacted.successor()).isSameAs(compacted.generation());
    assertThat(toCompacted.idOf(5)).isEqualTo(1);
    assertThat(toCompacted.idOf(4)).as("an id the compaction did not take over").isEqualTo(-1);
    assertThat(compacted.generation().succession()).isNull();
  }

  @Test
  void aHeldGenerationKeepsNoLocationIndexAlive() throws Exception {
    VectorLocationIndex first = new VectorLocationIndex();
    VectorLocationIndex second = new VectorLocationIndex();
    VectorLocationIndex third = new VectorLocationIndex();
    first.addVector(false, 100, new RID(3, 10));
    second.addVector(false, 100, new RID(3, 10));
    first.replacedBy(second, null);
    second.replacedBy(third, null);

    // what a search result of the first generation holds
    final VectorLocationIndex.Generation held = first.generation();
    final WeakReference<VectorLocationIndex> firstLocations = new WeakReference<>(first);
    final WeakReference<VectorLocationIndex> secondLocations = new WeakReference<>(second);
    first = null;
    second = null;

    for (int attempt = 0; attempt < 100 && (firstLocations.get() != null || secondLocations.get() != null); attempt++) {
      System.gc();
      Thread.sleep(10);
    }

    assertThat(firstLocations.get()).as("the location index the result was scored in").isNull();
    assertThat(secondLocations.get()).as("the location index that replaced it, replaced in turn").isNull();
    // self-check: the held generation still leads to the current one
    assertThat(held.succession().successor().succession().successor()).isSameAs(third.generation());
  }
}
