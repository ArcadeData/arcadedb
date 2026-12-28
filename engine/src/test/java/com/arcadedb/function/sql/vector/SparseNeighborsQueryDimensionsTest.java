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
package com.arcadedb.function.sql.vector;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.sparsevector.LSMSparseVectorIndex;
import com.arcadedb.index.sparsevector.RidScore;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * How {@code vector.sparseNeighbors} treats the dimensions its query names: a repeated dimension counts once with the sum
 * of its weights, the distinct ones are bounded by {@code queryMaxHeapElementsAllowedPerOp}, and what the search holds for
 * them is charged to the query heap budget.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SparseNeighborsQueryDimensionsTest extends TestHelper {
  private static final int    DOCS       = 100;
  private static final int    NNZ        = 20;
  private static final int    DIMENSIONS = DOCS * NNZ;
  private static final String TYPE_NAME  = "SparseDimsDoc";
  private static final String INDEX      = TYPE_NAME + "[tokens,weights]";

  @Test
  void aRepeatedDimensionScoresAsTheSumOfItsWeights() {
    createCorpus(1);

    final List<String> merged = search(new int[] { 1, 2, 21 }, new float[] { 3.0f, 0.5f, 1.0f }, null);
    final List<String> repeated = search(new int[] { 21, 1, 2, 1, 1 }, new float[] { 1.0f, 1.0f, 0.5f, 1.0f, 1.0f }, null);

    assertThat(merged).hasSize(2);
    assertThat(repeated).isEqualTo(merged);
  }

  @Test
  void aRepeatedDimensionCountsOnceAgainstTheElementLimit() {
    createCorpus(1);
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 2L);

    assertThat(search(repeated(1, 10_000), ones(10_000), null)).hasSize(1);
    assertThat(search(repeated(1, 10_000), ones(10_000), Map.of("groupBy", "grp"))).hasSize(1);
  }

  @Test
  void moreDistinctDimensionsThanTheElementLimitAreRefused() {
    createCorpus(1);
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 4L);

    assertThat(search(range(4), ones(4), null)).hasSize(1);
    assertThatThrownBy(() -> search(range(5), ones(5), null)).isInstanceOf(HeapLimitExceededException.class)
        .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP.getKey());
    assertThatThrownBy(() -> search(range(5), ones(5), Map.of("groupBy", "grp"))).isInstanceOf(HeapLimitExceededException.class);
  }

  @Test
  void theIndexApiAppliesTheElementLimitToo() {
    createCorpus(1);
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 4L);
    final LSMSparseVectorIndex index = bucketIndex();
    final Function<RID, Object> group = rid -> ((Document) rid.getRecord()).get("grp");

    database.transaction(() -> {
      assertThat(index.topK(repeated(1, 100), ones(100), 5, null)).hasSize(1);
      assertThatThrownBy(() -> index.topK(range(5), ones(5), 5, null)).isInstanceOf(HeapLimitExceededException.class);
      assertThatThrownBy(() -> index.topKGrouped(range(5), ones(5), 5, 1, null, group)).isInstanceOf(
          HeapLimitExceededException.class);
    });
  }

  @Test
  void whatASearchHoldsForItsDimensionsIsChargedToTheQueryHeapBudget() {
    createCorpus(1);
    final long reserved = QueryHeapBudget.getReservedBytes();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);

    assertThat(search(repeated(1, DIMENSIONS), ones(DIMENSIONS), null)).hasSize(1);
    assertThatThrownBy(() -> search(range(DIMENSIONS), ones(DIMENSIONS), null)).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());
    assertThatThrownBy(() -> search(range(DIMENSIONS), ones(DIMENSIONS), Map.of("groupBy", "grp"))).isInstanceOf(
        CommandExecutionException.class).hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());
    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(reserved);

    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(256L);
    assertThat(search(range(DIMENSIONS), ones(DIMENSIONS), null)).hasSize(10);
    assertThat(search(range(DIMENSIONS), ones(DIMENSIONS), Map.of("groupBy", "grp"))).isNotEmpty();
    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(reserved);
  }

  private List<String> search(final int[] indices, final float[] values, final Map<String, Object> options) {
    final List<String> rows = new ArrayList<>();
    final String call = "SELECT expand(vector.sparseNeighbors('" + INDEX + "', ?, ?, 10" + (options == null ? "" : ", ?") + "))";
    final Object[] arguments = options == null ? new Object[] { indices, values } : new Object[] { indices, values, options };
    try (final ResultSet resultSet = database.query("sql", call, arguments)) {
      while (resultSet.hasNext()) {
        final Result row = resultSet.next();
        rows.add(row.<Integer>getProperty("id") + "=" + row.<Float>getProperty("score"));
      }
    }
    return rows;
  }

  private LSMSparseVectorIndex bucketIndex() {
    final TypeIndex index = database.getSchema().getType(TYPE_NAME).getPolymorphicIndexByProperties("tokens", "weights");
    return (LSMSparseVectorIndex) index.getIndexesOnBuckets()[0];
  }

  private static int[] range(final int size) {
    final int[] indices = new int[size];
    for (int i = 0; i < size; i++)
      indices[i] = i;
    return indices;
  }

  private static int[] repeated(final int dimension, final int times) {
    final int[] indices = new int[times];
    for (int i = 0; i < times; i++)
      indices[i] = dimension;
    return indices;
  }

  private static float[] ones(final int size) {
    final float[] values = new float[size];
    for (int i = 0; i < size; i++)
      values[i] = 1.0f;
    return values;
  }

  /** Every document has its own {@link #NNZ} dimensions, and they are all in a segment on disk. */
  private void createCorpus(final int buckets) {
    database.transaction(() -> {
      database.getSchema().buildDocumentType().withName(TYPE_NAME).withTotalBuckets(buckets).create();
      database.command("sql", "CREATE PROPERTY " + TYPE_NAME + ".tokens ARRAY_OF_INTEGERS");
      database.command("sql", "CREATE PROPERTY " + TYPE_NAME + ".weights ARRAY_OF_FLOATS");
      database.command("sql", "CREATE PROPERTY " + TYPE_NAME + ".id INTEGER");
      database.command("sql", "CREATE PROPERTY " + TYPE_NAME + ".grp INTEGER");
      database.getSchema().buildTypeIndex(TYPE_NAME, new String[] { "tokens", "weights" }).withSparseVectorType()
          .withDimensions(DIMENSIONS).create();
    });
    database.transaction(() -> {
      for (int i = 0; i < DOCS; i++) {
        final int[] indices = new int[NNZ];
        final float[] values = new float[NNZ];
        for (int j = 0; j < NNZ; j++) {
          indices[j] = i * NNZ + j;
          values[j] = 0.5f + i * 0.001f;
        }
        final MutableDocument document = database.newDocument(TYPE_NAME);
        document.set("tokens", indices);
        document.set("weights", values);
        document.set("id", i);
        document.set("grp", i % 7);
        document.save();
      }
    });
    bucketIndex().flush();
  }
}
