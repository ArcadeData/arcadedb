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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Issue #14709: with the IDF modifier, a search inside a transaction counted {@code N} over the transaction's view of the type
 * but {@code df} over the committed postings only, so it scored differently from the same search after the commit, and a
 * transaction that deleted rows made {@code N < df} and a valid query was refused for a negative weight.
 */
class Issue14709SparseIdfTransactionDfTest extends TestHelper {
  private static final String QUERY = "SELECT name, score FROM (SELECT expand(`vector.sparseNeighbors`('S[t,w]', [1], [1.0], 10)))";

  @Test
  void pendingInsertsCountInTheDocumentFrequency() {
    createType();
    database.transaction(() -> {
      database.command("sql", "INSERT INTO S SET name = 'a', t = [1], w = [1.0]");
      for (int i = 0; i < 3; i++)
        database.command("sql", "INSERT INTO S SET name = 'other', t = [2], w = [1.0]");
    });

    final List<Double> inTx = new ArrayList<>();
    database.begin();
    for (int i = 0; i < 3; i++)
      database.command("sql", "INSERT INTO S SET name = 'new', t = [1], w = [1.0]");
    for (final Result row : rows(QUERY))
      inTx.add(score(row));
    database.commit();

    final List<Double> afterCommit = new ArrayList<>();
    for (final Result row : rows(QUERY))
      afterCommit.add(score(row));

    // N = 7, df = 4
    final double expected = idf(7, 4);
    assertThat(afterCommit).hasSize(4).allSatisfy(s -> assertThat(s).isCloseTo(expected, within(1e-5)));
    assertThat(inTx).hasSize(4).allSatisfy(s -> assertThat(s).isCloseTo(expected, within(1e-5)));
  }

  @Test
  void pendingDeletesAreRemovedFromTheDocumentFrequency() {
    createType();
    database.transaction(() -> {
      for (int i = 0; i < 5; i++)
        database.command("sql", "INSERT INTO S SET name = 'r" + i + "', t = [1], w = [1.0]");
    });

    database.begin();
    database.command("sql", "DELETE FROM S WHERE name <> 'r0'");
    final List<Result> inTx = rows(QUERY);
    database.commit();
    final List<Result> afterCommit = rows(QUERY);

    // N = 1, df = 1: the search answers instead of refusing a negative weight
    assertThat(inTx).hasSize(1);
    assertThat((String) inTx.getFirst().getProperty("name")).isEqualTo("r0");
    assertThat(score(inTx.getFirst())).isCloseTo(idf(1, 1), within(1e-5));
    assertThat(afterCommit).hasSize(1);
    assertThat(score(inTx.getFirst())).isCloseTo(score(afterCommit.getFirst()), within(1e-5));
  }

  @Test
  void anUpdateThatMovesARowToAnotherDimIsCountedOnce() {
    createType();
    database.transaction(() -> {
      for (int i = 0; i < 3; i++)
        database.command("sql", "INSERT INTO S SET name = 'r" + i + "', t = [1], w = [1.0]");
      database.command("sql", "INSERT INTO S SET name = 'x', t = [2], w = [1.0]");
    });

    database.begin();
    database.command("sql", "UPDATE S SET t = [2] WHERE name = 'r2'");
    database.command("sql", "UPDATE S SET w = [2.0] WHERE name = 'r1'");
    final List<Double> inTx = new ArrayList<>();
    for (final Result row : rows(QUERY))
      inTx.add(score(row));
    database.commit();

    final List<Double> afterCommit = new ArrayList<>();
    for (final Result row : rows(QUERY))
      afterCommit.add(score(row));

    // N = 4, df = 2 (r0 and r1, r1 rewritten with the same dim)
    assertThat(inTx).hasSize(2);
    assertThat(inTx.getFirst()).isCloseTo(2 * idf(4, 2), within(1e-5));
    assertThat(afterCommit).hasSize(2);
    for (int i = 0; i < inTx.size(); i++)
      assertThat(inTx.get(i)).isCloseTo(afterCommit.get(i), within(1e-5));
  }

  @Test
  void theTopHitInTheTransactionIsTheTopHitAfterCommit() {
    createType();
    database.transaction(() -> {
      database.command("sql", "INSERT INTO S SET name = 'A', t = [1], w = [1.1]");
      database.command("sql", "INSERT INTO S SET name = 'B', t = [2], w = [1.0]");
      for (int i = 0; i < 3; i++)
        database.command("sql", "INSERT INTO S SET name = 'filler', t = [3], w = [1.0]");
    });
    final String top1 = "SELECT name, score FROM (SELECT expand(`vector.sparseNeighbors`('S[t,w]', [1, 2], [1.0, 1.0], 1)))";

    database.begin();
    for (int i = 0; i < 4; i++)
      database.command("sql", "INSERT INTO S SET name = 'new', t = [1], w = [0.01]");
    final Result inTx = rows(top1).getFirst();
    database.commit();
    final Result afterCommit = rows(top1).getFirst();

    assertThat((String) afterCommit.getProperty("name")).isEqualTo("B");
    assertThat((String) inTx.getProperty("name")).isEqualTo("B");
    assertThat(score(inTx)).isCloseTo(score(afterCommit), within(1e-5));
  }

  private void createType() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE S");
      database.command("sql", "CREATE PROPERTY S.name STRING");
      database.command("sql", "CREATE PROPERTY S.t ARRAY_OF_INTEGERS");
      database.command("sql", "CREATE PROPERTY S.w ARRAY_OF_FLOATS");
      database.command("sql", "CREATE INDEX ON S (t, w) LSM_SPARSE_VECTOR "
          + "METADATA {\"dimensions\": 8, \"modifier\": \"IDF\", \"weightQuantization\": \"FP32\"}");
    });
  }

  private List<Result> rows(final String sql) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        rows.add(rs.next());
    }
    return rows;
  }

  private static double score(final Result row) {
    return ((Number) row.getProperty("score")).doubleValue();
  }

  private static double idf(final long n, final long df) {
    return Math.log((n - df + 0.5) / (df + 0.5) + 1.0);
  }
}
