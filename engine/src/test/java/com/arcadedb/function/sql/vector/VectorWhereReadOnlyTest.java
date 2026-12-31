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

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@code where} condition of a vector search only reads, like the {@code WHERE} of a query: a statement nested in it that
 * writes is refused.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class VectorWhereReadOnlyTest extends TestHelper {
  private static final String SPARSE = "`vector.sparseNeighbors`('Product[tokens,weights]', [1], [1.0], 3, {'where': \"%s\"})";
  private static final String DENSE  = "`vector.neighbors`('Passage[embedding]', [1.0, 0.0, 0.0, 0.0], 3, {'where': \"%s\"})";

  private static final List<String> WRITING = List.of(//
      "(INSERT INTO Category SET name = 'pens').size() > 0",//
      "(DELETE FROM Category).size() > 0",//
      "(UPDATE Category SET name = 'pens').size() > 0",//
      "(CREATE DOCUMENT TYPE Extra).size() > 0",//
      "name IN (SELECT name FROM (INSERT INTO Category SET name = 'pens'))");

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE DOCUMENT TYPE Category");
    database.command("sql", "CREATE DOCUMENT TYPE Product BUCKETS 2");
    database.command("sql", "CREATE PROPERTY Product.tokens ARRAY_OF_INTEGERS");
    database.command("sql", "CREATE PROPERTY Product.weights ARRAY_OF_FLOATS");
    database.command("sql", "CREATE INDEX ON Product (tokens, weights) LSM_SPARSE_VECTOR METADATA { dimensions: 10 }");
    database.command("sql", "CREATE DOCUMENT TYPE Passage");
    database.command("sql", "CREATE PROPERTY Passage.embedding ARRAY_OF_FLOATS");
    database.command("sql", "CREATE INDEX ON Passage (embedding) LSM_VECTOR METADATA { dimensions: 4, similarity: 'COSINE' }");

    database.transaction(() -> {
      database.newDocument("Category").set("name", "books").save();
      for (int i = 0; i < 4; i++) {
        database.newDocument("Product").set("tokens", new int[] { 1, 2 }).set("weights", new float[] { 1.0f, 0.5f }).save();
        database.newDocument("Passage").set("embedding", new float[] { 1.0f, 0.1f * i, 0.0f, 0.0f }).save();
      }
    });
  }

  @Test
  void aConditionOfASparseSearchRefusesAWritingStatement() {
    assertRefused(SPARSE);
  }

  @Test
  void aConditionOfADenseSearchRefusesAWritingStatement() {
    assertRefused(DENSE);
  }

  /** A condition is refused whatever the filter beside it holds, as the other conditions that are refused. */
  @Test
  void aConditionIsRefusedBesideAnEmptyFilter() {
    assertThatThrownBy(() -> search("`vector.sparseNeighbors`('Product[tokens,weights]', [1], [1.0], 3, {'filter': [], 'where': \""
        + WRITING.getFirst() + "\"})")).isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("'where'");
    assertUnchanged();
  }

  @Test
  void aConditionKeepsItsReadingSubQueries() {
    for (final String search : List.of(SPARSE, DENSE)) {
      assertThat(search(search.formatted("(SELECT FROM Category).size() > 0"))).isEqualTo(3);
      assertThat(search(search.formatted("(SELECT FROM Category WHERE name = 'pens').size() > 0"))).isZero();
      assertThat(search(search.formatted("(MATCH {type: Category, as: c} RETURN c).size() > 0"))).isEqualTo(3);
    }
  }

  /** Searches inside a transaction, as a server request does: a statement that writes would have one to write in. */
  private void assertRefused(final String search) {
    for (final String condition : WRITING)
      assertThatThrownBy(() -> database.transaction(() -> search(search.formatted(condition)))).as(condition)
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("'where'");
    assertUnchanged();
  }

  private void assertUnchanged() {
    assertThat(database.getSchema().existsType("Extra")).isFalse();
    assertThat(database.countType("Category", false)).isEqualTo(1);
    try (final ResultSet rs = database.query("sql", "SELECT name FROM Category")) {
      assertThat(rs.next().<String>getProperty("name")).isEqualTo("books");
    }
  }

  /** Returns how many neighbors the search answered. */
  private int search(final String function) {
    try (final ResultSet rs = database.query("sql", "SELECT " + function + " AS hits")) {
      return rs.next().<List<?>>getProperty("hits").size();
    }
  }
}
