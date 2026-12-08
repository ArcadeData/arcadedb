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
package com.arcadedb.server.grpc;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The search RPCs are "a pure translation" onto {@code com.arcadedb.query.search}, so a count the shared service refuses
 * (HTTP and MCP answer 400 for {@code k} or {@code limit} below 1) has to reach it. The bridge forwarded a count only when
 * it was above zero, which turned a negative one into the default: {@code k = -1} answered 10 rows, {@code limit = -1}
 * the default page, where HTTP refuses both. Zero keeps its documented meaning, "use the server default".
 */
class GrpcSearchNegativeCountTest {
  private static final String DB_PATH = "./target/databases/GrpcSearchNegativeCountTest";

  private DatabaseFactory factory;
  private Database        database;

  @BeforeEach
  void setUp() {
    FileUtils.deleteRecursively(new File(DB_PATH));
    factory = new DatabaseFactory(DB_PATH);
    database = factory.create();
    database.command("sql", "CREATE VERTEX TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.title STRING");
    database.command("sql", "CREATE PROPERTY Doc.embedding ARRAY_OF_FLOATS");
    database.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {dimensions: 3, similarity: 'COSINE'}");
    database.command("sql", "CREATE INDEX ON Doc (title) FULL_TEXT");
    database.transaction(() -> {
      for (int i = 0; i < 15; i++)
        database.newVertex("Doc").set("title", "alpha beta " + i).set("embedding", new float[] { 1f, i / 10f, 0.5f }).save();
    });
  }

  @AfterEach
  void tearDown() {
    if (database != null)
      database.close();
    if (factory != null)
      factory.close();
    FileUtils.deleteRecursively(new File(DB_PATH));
  }

  @Test
  void aNegativeVectorSearchCountIsRefusedAndZeroKeepsTheDefault() {
    final GrpcEncodingBudget budget = GrpcEncodingBudget.ofDefault();

    assertThatThrownBy(() -> GrpcVectorSearch.search(database, vectorRequest(-1), budget)).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("'k' must be between 1 and");
    assertThat(GrpcVectorSearch.search(database, vectorRequest(0), budget).getCount()).as("0 means the server default of 10").isEqualTo(10);
    assertThat(GrpcVectorSearch.search(database, vectorRequest(3), budget).getCount()).isEqualTo(3);
  }

  @Test
  void aNegativeHybridSearchCountIsRefused() {
    final HybridSearchRequest request = HybridSearchRequest.newBuilder().setVectorIndexName("Doc[embedding]")
        .addAllQueryVector(List.of(1f, 0.2f, 0.5f)).setK(-7).build();

    assertThatThrownBy(() -> GrpcVectorSearch.hybridSearch(database, request, GrpcEncodingBudget.ofDefault())).isInstanceOf(
        IllegalArgumentException.class).hasMessageContaining("'k' must be between 1 and");
  }

  @Test
  void aNegativeExpandDepthIsRefusedAndZeroKeepsTheDefault() {
    final GrpcEncodingBudget budget = GrpcEncodingBudget.ofDefault();

    assertThatThrownBy(() -> GrpcVectorSearch.hybridSearch(database, expandRequest(-1), budget)).isInstanceOf(
        IllegalArgumentException.class).hasMessageContaining("expand.maxDepth must be between 1 and");
    assertThat(GrpcVectorSearch.hybridSearch(database, expandRequest(0), budget).getCount()).as("0 means the default depth of 1")
        .isEqualTo(3);
    assertThat(GrpcVectorSearch.hybridSearch(database, expandRequest(2), budget).getCount()).isEqualTo(3);
  }

  @Test
  void aNegativeFullTextLimitIsRefusedAndZeroKeepsTheDefault() {
    final GrpcEncodingBudget budget = GrpcEncodingBudget.ofDefault();
    final FullTextSearchRequest negative = FullTextSearchRequest.newBuilder().setTypeName("Doc").addProperties("title")
        .setQueryText("alpha").setLimit(-1).build();

    assertThatThrownBy(() -> GrpcVectorSearch.fullTextSearch(database, negative, budget)).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("'limit' must be between 1 and");
    final FullTextSearchRequest unset = FullTextSearchRequest.newBuilder().setTypeName("Doc").addProperties("title")
        .setQueryText("alpha").build();
    assertThat(GrpcVectorSearch.fullTextSearch(database, unset, budget).getCount()).as("unset means the server default of 10").isEqualTo(10);
  }

  private static HybridSearchRequest expandRequest(final int maxDepth) {
    return HybridSearchRequest.newBuilder().setVectorIndexName("Doc[embedding]").addAllQueryVector(List.of(1f, 0.2f, 0.5f)).setK(3)
        .setExpand(HybridExpand.newBuilder().setMaxDepth(maxDepth)).build();
  }

  private static VectorSearchRequest vectorRequest(final int k) {
    return VectorSearchRequest.newBuilder().setIndexName("Doc[embedding]").addAllQueryVector(List.of(1f, 0.2f, 0.5f)).setK(k)
        .build();
  }
}
