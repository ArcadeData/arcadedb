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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class RidSetTest extends TestHelper {

  @Test
  void addAndContains() {
    final RidSet set = new RidSet();
    final RID rid1 = new RID(1, 100);
    final RID rid2 = new RID(1, 200);
    final RID rid3 = new RID(2, 100);

    // Test add() returns true when adding new element
    assertThat(set.add(rid1)).isTrue();
    assertThat(set.add(rid2)).isTrue();
    assertThat(set.add(rid3)).isTrue();

    // Test add() returns false when adding duplicate
    assertThat(set.add(rid1)).isFalse();
    assertThat(set.add(rid2)).isFalse();

    // Test contains()
    assertThat(set.contains(rid1)).isTrue();
    assertThat(set.contains(rid2)).isTrue();
    assertThat(set.contains(rid3)).isTrue();
    assertThat(set.contains(new RID(3, 300))).isFalse();

    // Test size()
    assertThat(set.size()).isEqualTo(3);
  }

  @Test
  void primitivePairApiMatchesRidApi() {
    final RidSet set = new RidSet();
    assertThat(set.add(4, 777)).isTrue();
    assertThat(set.add(4, 777)).isFalse();
    assertThat(set.contains(4, 777)).isTrue();
    assertThat(set.contains(new RID(4, 777))).isTrue();
    assertThat(set.remove(4, 777)).isTrue();
    assertThat(set.contains(4, 777)).isFalse();
    assertThat(set.size()).isZero();
  }

  @Test
  void allBitsIncludingBit63UsableAfter64BitPacking() {
    final RidSet set = new RidSet();
    // Position 63 was an unused slot under the old 63-bit-per-long packing (masked as Long.MIN_VALUE in a "> 0" compare). After switching to full 64-bit
    // packing the bit is usable; this guards against a regression that would silently drop every 64th position.
    for (int i = 0; i < 128; i++)
      assertThat(set.add(7, i)).isTrue();
    for (int i = 0; i < 128; i++)
      assertThat(set.contains(7, i)).isTrue();
    assertThat(set.size()).isEqualTo(128);
  }

  @Test
  void iteratorVisitsEverySetBitOnceAcrossWordBoundaries() {
    final RidSet set = new RidSet();
    final long[] positions = { 0, 1, 63, 64, 65, 127, 128, 4096, 1_000_000 };
    for (final long p : positions)
      set.add(3, p);

    final Set<Long> seen = new HashSet<>();
    for (final RID rid : set) {
      assertThat(rid.getBucketId()).isEqualTo(3);
      assertThat(seen.add(rid.getPosition())).isTrue();
    }
    assertThat(seen).hasSize(positions.length);
    for (final long p : positions)
      assertThat(seen).contains(p);
  }

  @Test
  void remove() {
    final RidSet set = new RidSet();
    final RID rid1 = new RID(1, 100);
    final RID rid2 = new RID(1, 200);

    set.add(rid1);
    set.add(rid2);

    // Test remove() returns true when element exists
    assertThat(set.remove(rid1)).isTrue();
    assertThat(set.contains(rid1)).isFalse();
    assertThat(set.size()).isEqualTo(1);

    // Test remove() returns false when element doesn't exist
    assertThat(set.remove(rid1)).isFalse();
    assertThat(set.size()).isEqualTo(1);

    // Remove remaining element
    assertThat(set.remove(rid2)).isTrue();
    assertThat(set.isEmpty()).isTrue();
  }

  @Test
  void addAll() {
    final RidSet set = new RidSet();
    final RID rid1 = new RID(1, 100);
    final RID rid2 = new RID(1, 200);
    final RID rid3 = new RID(2, 100);

    final List<RID> rids = Arrays.asList(rid1, rid2, rid3);

    // Test addAll() returns true when any element is added
    assertThat(set.addAll(rids)).isTrue();
    assertThat(set.size()).isEqualTo(3);

    // Test addAll() returns false when all elements already exist
    assertThat(set.addAll(rids)).isFalse();
    assertThat(set.size()).isEqualTo(3);

    // Test addAll() returns true when at least one element is new
    final List<RID> moreRids = Arrays.asList(rid2, new RID(3, 100));
    assertThat(set.addAll(moreRids)).isTrue();
    assertThat(set.size()).isEqualTo(4);
  }

  @Test
  void iteratorWithContext() {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);

    final RidSet set = new RidSet(context);
    final RID rid1 = new RID(1, 100);
    final RID rid2 = new RID(1, 200);
    final RID rid3 = new RID(2, 100);

    set.add(rid1);
    set.add(rid2);
    set.add(rid3);

    // Test iterator works with context
    final Set<RID> iteratedRids = new HashSet<>();
    for (final RID rid : set) {
      iteratedRids.add(rid);
    }

    assertThat(iteratedRids.size()).isEqualTo(3);
    assertThat(iteratedRids.contains(rid1)).isTrue();
    assertThat(iteratedRids.contains(rid2)).isTrue();
    assertThat(iteratedRids.contains(rid3)).isTrue();
  }

  @Test
  void clear() {
    final RidSet set = new RidSet();
    final RID rid1 = new RID(1, 100);
    final RID rid2 = new RID(1, 200);

    set.add(rid1);
    set.add(rid2);

    assertThat(set.isEmpty()).isFalse();
    assertThat(set.size()).isEqualTo(2);

    set.clear();

    assertThat(set.isEmpty()).isTrue();
    assertThat(set.size()).isEqualTo(0);
    assertThat(set.contains(rid1)).isFalse();
    assertThat(set.contains(rid2)).isFalse();
  }

  @Test
  void containsAll() {
    final RidSet set = new RidSet();
    final RID rid1 = new RID(1, 100);
    final RID rid2 = new RID(1, 200);
    final RID rid3 = new RID(2, 100);

    set.add(rid1);
    set.add(rid2);

    assertThat(set.containsAll(Arrays.asList(rid1, rid2))).isTrue();
    assertThat(set.containsAll(Arrays.asList(rid1, rid2, rid3))).isFalse();
  }

  @Test
  void removeAll() {
    final RidSet set = new RidSet();
    final RID rid1 = new RID(1, 100);
    final RID rid2 = new RID(1, 200);
    final RID rid3 = new RID(2, 100);

    set.add(rid1);
    set.add(rid2);
    set.add(rid3);

    set.removeAll(Arrays.asList(rid1, rid3));

    assertThat(set.size()).isEqualTo(1);
    assertThat(set.contains(rid1)).isFalse();
    assertThat(set.contains(rid2)).isTrue();
    assertThat(set.contains(rid3)).isFalse();
  }

  @Test
  void scatteredRidsTakeMemoryByTheirNumberNotByTheirHighestPosition() {
    final RidSet set = new RidSet();
    for (int bucket = 0; bucket < 8; bucket++)
      for (int i = 0; i < 12; i++)
        set.add(bucket, i * 400_000L);

    // 96 pages of 512 bytes and 8 directories of 2,048 references: a bitmap reaching position 4.4M in 8 buckets would take 8 MB
    assertThat(set.getAllocatedBytes()).isLessThan(256 * 1024L);
  }

  @Test
  void denseRidsTakeAboutABitEach() {
    final RidSet set = new RidSet();
    final int count = 1_000_000;
    for (int i = 0; i < count; i++)
      set.add(2, i);

    assertThat(set.size()).isEqualTo(count);
    assertThat(set.getAllocatedBytes()).isBetween(count / 8L, count / 8L + 16 * 1024);
  }

  @Test
  void behavesAsASetOfRidsAcrossPagesAndBuckets() {
    final RidSet set = new RidSet();
    final Set<RID> model = new HashSet<>();
    final Random random = new Random(42);
    // positions around the page edges, in buckets past the initial directory, growing up and down
    final long[] bases = { 0, 4_095, 4_096, 8_191, 1_000_000, 70_000, 5, 1L << 30 };
    for (int i = 0; i < 20_000; i++) {
      final int bucket = random.nextInt(20);
      final long position = bases[random.nextInt(bases.length)] + random.nextInt(200);
      final RID rid = new RID(bucket, position);
      if (random.nextInt(4) == 0)
        assertThat(set.remove(rid)).isEqualTo(model.remove(rid));
      else
        assertThat(set.add(rid)).isEqualTo(model.add(rid));
      assertThat(set.contains(rid)).isEqualTo(model.contains(rid));
    }

    assertThat(set.size()).isEqualTo(model.size());
    final List<RID> iterated = new ArrayList<>();
    for (final RID rid : set)
      iterated.add(rid);
    assertThat(iterated).doesNotHaveDuplicates().containsExactlyInAnyOrderElementsOf(model);
    // bucket by bucket, in position order
    assertThat(iterated).isSortedAccordingTo(Comparator.comparingInt(RID::getBucketId).thenComparingLong(RID::getPosition));
    assertThat(set.contains(19, 2L << 30)).isFalse();
    assertThat(set.contains(500, 0)).isFalse();
  }

  @Test
  void ridsOfLinkedDatabasesDoNotSizeTheDirectoryByTheirBucketId() {
    final RidSet set = new RidSet();
    final int first = RID.linkedBucketId(1, 3);
    final int last = RID.linkedBucketId(RID.MAX_LINK, RID.MAX_LINK_BUCKET);

    assertThat(set.add(3, 7)).isTrue();
    assertThat(set.add(first, 7)).isTrue();
    assertThat(set.add(last, 7)).isTrue();
    assertThat(set.add(first, 7)).isFalse();

    assertThat(set.size()).isEqualTo(3);
    assertThat(set.contains(first, 7)).isTrue();
    assertThat(set.contains(RID.linkedBucketId(2, 3), 7)).isFalse();
    assertThat(set.content.length).isLessThan(1000);

    final List<RID> iterated = new ArrayList<>();
    for (final RID rid : set)
      iterated.add(rid);
    assertThat(iterated).containsExactlyInAnyOrder(new RID(3, 7), new RID(first, 7), new RID(last, 7));

    // the highest link and bucket still allocate only what they hold
    assertThat(set.getAllocatedBytes()).isLessThan(100L * 1024 * 1024);

    assertThat(set.remove(first, 7)).isTrue();
    assertThat(set.remove(first, 7)).isFalse();
    assertThat(set.contains(first, 7)).isFalse();
    assertThat(set.contains(3, 7)).isTrue();
    assertThat(set.size()).isEqualTo(2);

    set.clear();
    assertThat(set.contains(last, 7)).isFalse();
    assertThat(set.iterator().hasNext()).isFalse();
  }
}
