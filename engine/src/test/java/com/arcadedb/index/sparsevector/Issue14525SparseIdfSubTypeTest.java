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
package com.arcadedb.index.sparsevector;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14525
 * <p>
 * The IDF of a sparse index on a type with a sub-type counts {@code N} over the same buckets as the document frequency: the
 * parent index holds the sub-type's postings, so {@code N} counts the sub-type's records too. It counted the parent's own
 * records only: 4 sub-type records holding dim 0 and 1 parent record gave {@code ln((1 - 4 + 0.5) / 4.5 + 1) < 0}, and the
 * query was refused.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14525SparseIdfSubTypeTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE S");
      database.command("sql", "CREATE PROPERTY S.t ARRAY_OF_INTEGERS");
      database.command("sql", "CREATE PROPERTY S.w ARRAY_OF_FLOATS");
      database.command("sql",
          "CREATE INDEX ON S (t, w) LSM_SPARSE_VECTOR METADATA {dimensions: 4, modifier: 'IDF', weightQuantization: 'FP32'}");
      database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS S");
    });
    database.transaction(() -> {
      for (int i = 0; i < 4; i++)
        database.command("sql", "INSERT INTO C SET t = [0], w = [1.0]");
      database.command("sql", "INSERT INTO S SET t = [1], w = [1.0]");
    });
  }

  @Test
  void theParentIndexCountsTheSubTypeRecordsInN() {
    // N = 5 (1 S + 4 C), df(0) = 4
    assertThat(scores("S[t,w]")).hasSize(4).allSatisfy(s -> assertThat(s).isCloseTo(idf(5, 4), within(1e-4)));

    database.transaction(() -> {
      for (int i = 0; i < 9; i++)
        database.command("sql", "INSERT INTO S SET t = [1], w = [1.0]");
    });
    // N = 14, df(0) = 4
    assertThat(scores("S[t,w]")).hasSize(4).allSatisfy(s -> assertThat(s).isCloseTo(idf(14, 4), within(1e-4)));
  }

  /** The sub-type index shares the bucket indexes of the parent's: N and df count the same population there too. */
  @Test
  void theSubTypeIndexScoresFromTheSamePopulation() {
    assertThat(scores("C[t,w]")).hasSize(4).allSatisfy(s -> assertThat(s).isCloseTo(idf(5, 4), within(1e-4)));
  }

  /**
   * Every bucket of every level of the hierarchy is part of the population, whatever the number of buckets of each type, and
   * whichever type of it is searched.
   */
  @Test
  void everyBucketOfEveryLevelOfAHierarchyCountsInN() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE P BUCKETS 2");
      database.command("sql", "CREATE PROPERTY P.t ARRAY_OF_INTEGERS");
      database.command("sql", "CREATE PROPERTY P.w ARRAY_OF_FLOATS");
      database.command("sql",
          "CREATE INDEX ON P (t, w) LSM_SPARSE_VECTOR METADATA {dimensions: 4, modifier: 'IDF', weightQuantization: 'FP32'}");
      database.command("sql", "CREATE DOCUMENT TYPE M EXTENDS P BUCKETS 3");
      database.command("sql", "CREATE DOCUMENT TYPE L EXTENDS M BUCKETS 2");
    });
    database.transaction(() -> {
      // dim 0 held by 6 records: 3 of the leaf, 2 of the middle type, 1 of the root. The 7 others hold dim 1.
      for (int i = 0; i < 3; i++)
        database.command("sql", "INSERT INTO L SET t = [0], w = [1.0]");
      for (int i = 0; i < 2; i++)
        database.command("sql", "INSERT INTO M SET t = [0], w = [1.0]");
      database.command("sql", "INSERT INTO P SET t = [0], w = [1.0]");
      for (int i = 0; i < 4; i++)
        database.command("sql", "INSERT INTO P SET t = [1], w = [1.0]");
      for (int i = 0; i < 2; i++)
        database.command("sql", "INSERT INTO M SET t = [1], w = [1.0]");
      database.command("sql", "INSERT INTO L SET t = [1], w = [1.0]");
    });

    // N = 13 (every record of the three types), df(0) = 6; a search of a type answers the records of the type and its sub-types
    final Map<String, Integer> expectedRows = Map.of("P", 6, "M", 5, "L", 3);
    for (final Map.Entry<String, Integer> expected : expectedRows.entrySet())
      assertThat(scores(expected.getKey() + "[t,w]")).as(expected.getKey()).hasSize(expected.getValue())
          .allSatisfy(s -> assertThat(s).isCloseTo(idf(13, 6), within(1e-4)));
  }

  /** The records the querying transaction wrote count in N, as the records of a type count in {@code count(*)} inside it. */
  @Test
  void theRecordsOfTheQueryingTransactionCountInN() {
    database.transaction(() -> {
      for (int i = 0; i < 3; i++)
        database.command("sql", "INSERT INTO C SET t = [1], w = [1.0]");
      database.command("sql", "INSERT INTO S SET t = [1], w = [1.0]");

      // N = 9 (the 5 committed + 4 pending, 3 of them of the sub-type), df(0) = 4
      assertThat(scores("S[t,w]")).hasSize(4).allSatisfy(s -> assertThat(s).isCloseTo(idf(9, 4), within(1e-4)));
    });
    // the same once committed
    assertThat(scores("S[t,w]")).hasSize(4).allSatisfy(s -> assertThat(s).isCloseTo(idf(9, 4), within(1e-4)));
  }

  private List<Double> scores(final String index) {
    final List<Double> scores = new ArrayList<>();
    try (final ResultSet rs = database.query("sql",
        "SELECT score FROM (SELECT expand(`vector.sparseNeighbors`('" + index + "', [0], [1.0], 10)))")) {
      while (rs.hasNext())
        scores.add(rs.next().<Number>getProperty("score").doubleValue());
    }
    return scores;
  }

  private static double idf(final long n, final long df) {
    return Math.log((n - df + 0.5) / (df + 0.5) + 1.0);
  }
}
