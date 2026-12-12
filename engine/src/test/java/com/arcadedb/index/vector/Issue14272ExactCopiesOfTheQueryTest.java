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

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14272: on a small index the default-beam graph walk left exact copies of the query vector (distance 0)
 * out of the top-k while farther vectors filled the rows. A small index is answered by an exact scan.
 */
class Issue14272ExactCopiesOfTheQueryTest extends TestHelper {
  private static final int DIMENSIONS = 32;

  @Test
  void euclideanReturnsEveryExactCopy() {
    assertEveryCopyReturned("EUCLIDEAN", 3000, 80, 1);
  }

  @Test
  void cosineReturnsEveryExactCopy() {
    assertEveryCopyReturned("COSINE", 3000, 80, 2);
  }

  @Test
  void dotProductReturnsEveryExactCopy() {
    assertEveryCopyReturned("DOT_PRODUCT", 2000, 80, 3);
  }

  private void assertEveryCopyReturned(final String similarity, final int n, final int copies, final long seed) {
    database.command("sql", "create vertex type D" + similarity);
    database.command("sql", "create property D" + similarity + ".v ARRAY_OF_FLOATS");
    database.command("sql", "create property D" + similarity + ".k INTEGER");
    database.command("sql",
        "create index on D" + similarity + " (v) LSM_VECTOR METADATA {dimensions:" + DIMENSIONS + ", similarity:'" + similarity + "'}");

    final Random random = new Random(seed);
    final float[] copy = new float[DIMENSIONS];
    for (int j = 0; j < DIMENSIONS; j++)
      copy[j] = (float) random.nextGaussian();
    final List<Integer> positions = new ArrayList<>();
    for (int i = 0; i < n; i++)
      positions.add(i);
    Collections.shuffle(positions, random);
    final Set<Integer> duplicated = new HashSet<>(positions.subList(0, copies));

    database.begin();
    for (int i = 0; i < n; i++) {
      final float[] v = new float[DIMENSIONS];
      if (duplicated.contains(i))
        System.arraycopy(copy, 0, v, 0, DIMENSIONS);
      else
        for (int j = 0; j < DIMENSIONS; j++)
          v[j] = (float) random.nextGaussian();
      database.newVertex("D" + similarity).set("k", i).set("v", v).save();
    }
    database.commit();

    for (final int k : new int[] { copies, copies + 5, 100 }) {
      final Set<Integer> got = new HashSet<>();
      try (final ResultSet rs = database.query("sql",
          "select k from (select expand(vector.neighbors('D" + similarity + "[v]', :q, " + k + ")))", Map.of("q", copy))) {
        while (rs.hasNext())
          got.add(rs.next().<Number>getProperty("k").intValue());
      }
      final Set<Integer> missing = new HashSet<>(duplicated);
      missing.removeAll(got);
      assertThat(missing).as(similarity + " k=" + k + ": exact copies missing").isEmpty();
      assertThat(got).hasSize(Math.min(k, n));
    }
  }
}
