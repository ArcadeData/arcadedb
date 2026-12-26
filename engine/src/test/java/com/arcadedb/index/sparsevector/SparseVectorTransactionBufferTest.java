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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionIndexContext;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;

import org.assertj.core.data.Offset;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Write-path regression test for {@code LSM_SPARSE_VECTOR} (issue #5411).
 * <p>
 * A sparse vector contributes one posting per non-zero dimension, so a single record produces
 * tens to hundreds of transaction index entries instead of the one entry an LSM-Tree index
 * produces. Routing each of those through {@link TransactionIndexContext}'s key-ordered
 * {@code TreeMap} (plus a per-key {@code HashMap}) made transaction bookkeeping dominate the
 * build: profiling a 100k x 130-nnz load showed ~87% of wall clock inside
 * {@code TransactionIndexContext}, against ~14% in the memtable that actually stores the data.
 * <p>
 * The sparse index declares {@link IndexInternal#isTransactionKeyOrderRequired()} {@code false}
 * so its postings land on an append-only lane that replays in insertion order. These tests pin
 * both halves: that the ordered lane stays unused, and that the ordering semantics the ordered
 * lane used to provide (last operation on a posting wins; rollback discards) are preserved.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class SparseVectorTransactionBufferTest extends TestHelper {

  private static final int    DIMENSIONS = 256;
  private static final String TYPE_NAME  = "BufferedSparseDoc";
  private static final String IDX_NAME   = "BufferedSparseDoc[tokens,weights]";

  @Test
  void postingsSkipTheKeyOrderedTransactionMap() {
    createSchema();

    final int docs = 20;
    final int nnz  = 8;

    database.begin();
    for (int i = 0; i < docs; i++)
      newDoc(dims(nnz, i), weights(nnz)).save();

    final TransactionIndexContext changes = ((DatabaseInternal) database).getTransaction().getIndexChanges();
    for (final String subIndex : subIndexNames()) {
      assertThat(changes.getIndexKeys(subIndex))
          .as("sparse postings must not populate the key-ordered TreeMap lane of index '%s'", subIndex)
          .isNull();
    }
    // ...while still being queued: the totals must account for every posting of every record.
    int queued = 0;
    for (final String subIndex : subIndexNames())
      queued += changes.getTotalEntriesByIndex(subIndex);
    assertThat(queued).as("every posting must be queued for commit replay").isEqualTo(docs * nnz);
    assertThat(changes.getTotalEntries()).isEqualTo(docs * nnz);
    assertThat(changes.isEmpty()).isFalse();

    database.commit();

    // The postings really reached the engine.
    assertThat(topKRids(dims(nnz, 0), weights(nnz), 5)).isNotEmpty();
  }

  @Test
  void rollbackDiscardsQueuedPostings() {
    createSchema();

    database.begin();
    newDoc(new int[] { 1, 2, 3 }, new float[] { 1f, 1f, 1f }).save();
    assertThat(((DatabaseInternal) database).getTransaction().getIndexChanges().isEmpty()).isFalse();
    database.rollback();

    assertThat(((DatabaseInternal) database).getTransaction() == null || ((DatabaseInternal) database).getTransaction().getIndexChanges().isEmpty()).isTrue();
    assertThat(topKRids(new int[] { 1, 2, 3 }, new float[] { 1f, 1f, 1f }, 5)).isEmpty();
  }

  @Test
  void deleteAfterInsertInTheSameTransactionLeavesNoPosting() {
    createSchema();

    database.transaction(() -> {
      final MutableDocument doc = newDoc(new int[] { 4, 5 }, new float[] { 0.5f, 0.5f });
      doc.save();
      doc.delete();
    });

    assertThat(topKRids(new int[] { 4, 5 }, new float[] { 1f, 1f }, 5)).isEmpty();
  }

  @Test
  void updateInTheSameTransactionKeepsTheLastWeight() {
    createSchema();

    final RID[] rid = new RID[1];
    database.transaction(() -> {
      final MutableDocument doc = newDoc(new int[] { 7 }, new float[] { 0.1f });
      doc.save();
      rid[0] = doc.getIdentity();
      doc.set("weights", new float[] { 0.9f });
      doc.save();
    });

    // A single document with a single dim: the surviving weight decides the score.
    final ResultSet rs = database.query("sql", "SELECT expand(`vector.sparseNeighbors`(?, ?, ?, ?))",
        IDX_NAME, new int[] { 7 }, new float[] { 1.0f }, 5);
    assertThat(rs.hasNext()).isTrue();
    final Result r = rs.next();
    assertThat((RID) r.getProperty("@rid")).isEqualTo(rid[0]);
    assertThat(((Number) r.getProperty("score")).floatValue()).isCloseTo(0.9f, Offset.offset(1e-4f));
  }

  @Test
  void reinsertAfterDeleteInTheSameTransactionKeepsThePosting() {
    createSchema();

    database.transaction(() -> newDoc(new int[] { 9 }, new float[] { 0.4f }).save());

    database.transaction(() -> {
      final MutableDocument doc = database.iterateType(TYPE_NAME, false).next().asDocument().modify();
      doc.delete();
      newDoc(new int[] { 9 }, new float[] { 0.7f }).save();
    });

    final List<RID> found = topKRids(new int[] { 9 }, new float[] { 1.0f }, 5);
    assertThat(found).hasSize(1);
  }

  // ---------- helpers ----------

  private void createSchema() {
    database.transaction(() -> {
      final DocumentType type = database.getSchema().createDocumentType(TYPE_NAME);
      type.createProperty("tokens", Type.ARRAY_OF_INTEGERS);
      type.createProperty("weights", Type.ARRAY_OF_FLOATS);
      database.getSchema()
          .buildTypeIndex(TYPE_NAME, new String[] { "tokens", "weights" })
          .withSparseVectorType()
          .withDimensions(DIMENSIONS)
          .create();
    });
  }

  private MutableDocument newDoc(final int[] tokens, final float[] weights) {
    return database.newDocument(TYPE_NAME).set("tokens", tokens).set("weights", weights);
  }

  private static int[] dims(final int nnz, final int seed) {
    final int[] d = new int[nnz];
    for (int i = 0; i < nnz; i++)
      d[i] = (seed * 3 + i * 7) % DIMENSIONS;
    java.util.Arrays.sort(d);
    for (int i = 1; i < nnz; i++)
      if (d[i] <= d[i - 1])
        d[i] = d[i - 1] + 1;
    return d;
  }

  private static float[] weights(final int nnz) {
    final float[] w = new float[nnz];
    for (int i = 0; i < nnz; i++)
      w[i] = 0.1f + i * 0.05f;
    return w;
  }

  private List<String> subIndexNames() {
    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName(IDX_NAME);
    final List<String> names = new ArrayList<>();
    for (final IndexInternal idx : typeIndex.getIndexesOnBuckets())
      names.add(idx.getName());
    return names;
  }

  private List<RID> topKRids(final int[] tokens, final float[] weights, final int k) {
    final ResultSet rs = database.query("sql", "SELECT expand(`vector.sparseNeighbors`(?, ?, ?, ?))",
        IDX_NAME, tokens, weights, k);
    final List<RID> rids = new ArrayList<>();
    while (rs.hasNext())
      rids.add((RID) rs.next().getProperty("@rid"));
    return rids;
  }

  /*
   * With the IDF modifier, a search inside a transaction counted {@code N} over the transaction's view of the type
   * but {@code df} over the committed postings only, so it scored differently from the same search after the commit, and a
   * transaction that deleted rows made {@code N < df} and a valid query was refused for a negative weight.
   */

  private static final String QUERY = "SELECT name, score FROM (SELECT expand(`vector.sparseNeighbors`('S[t,w]', [1], [1.0], 10)))";

  // Regression: #14709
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

  // Regression: #14709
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

  // Regression: #14709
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

  // Regression: #14709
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
