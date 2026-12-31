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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.function.coll;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An index outside the list is ignored by apoc.coll.insert / apoc.coll.remove, as in APOC, instead of raising an error;
 * the ArcadeDB coll.insert / coll.remove keep refusing it (#6403).
 * Neo4j 5.26.33 + APOC 5.26.33 answer the list unchanged for such an index.
 */
class CollIndexBoundsTest {

  private final CollInsert insert = new ApocCollInsert();
  private final CollRemove remove = new ApocCollRemove();

  // Regression: #13795
  @Test
  void insertIgnoresAnIndexPastTheEnd() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) insert.execute(new Object[] { new ArrayList<>(List.of(1, 2)), 5L, 9 }, null);
    assertThat(result).containsExactly(1, 2);
  }

  // Regression: #13795
  @Test
  void insertIgnoresAnIndexOnePastTheEnd() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) insert.execute(new Object[] { new ArrayList<>(List.of(1, 2)), 3L, 9 }, null);
    assertThat(result).containsExactly(1, 2);
  }

  // Regression: #13795
  @Test
  void insertIgnoresANegativeIndex() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) insert.execute(new Object[] { new ArrayList<>(List.of(1, 2)), -1L, 9 }, null);
    assertThat(result).containsExactly(1, 2);
  }

  // Regression: #13795
  @Test
  void insertIgnoresAnIndexInAnEmptyList() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) insert.execute(new Object[] { new ArrayList<>(), 5L, 9 }, null);
    assertThat(result).isEmpty();
  }

  // Regression: #13795
  @Test
  void insertStillInsertsInRange() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) insert.execute(new Object[] { new ArrayList<>(List.of(1, 2)), 1L, 9 }, null);
    assertThat(result).containsExactly(1, 9, 2);
  }

  // Regression: #13795
  @Test
  void removeIgnoresAnIndexPastTheEnd() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) remove.execute(new Object[] { new ArrayList<>(List.of(1, 2, 3)), 5L }, null);
    assertThat(result).containsExactly(1, 2, 3);
  }

  // Regression: #13795
  @Test
  void removeIgnoresAnIndexEqualToTheSize() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) remove.execute(new Object[] { new ArrayList<>(List.of(1, 2, 3)), 3L }, null);
    assertThat(result).containsExactly(1, 2, 3);
  }

  // Regression: #13795
  @Test
  void removeIgnoresANegativeIndex() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) remove.execute(new Object[] { new ArrayList<>(List.of(1, 2, 3)), -1L }, null);
    assertThat(result).containsExactly(1, 2, 3);
  }

  // Regression: #13795
  @Test
  void removeIgnoresAnIndexInAnEmptyList() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) remove.execute(new Object[] { new ArrayList<>(), 0L }, null);
    assertThat(result).isEmpty();
  }

  // Regression: #13795
  @Test
  void removeStillRemovesInRange() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) remove.execute(new Object[] { new ArrayList<>(List.of(1, 2, 3)), 1L }, null);
    assertThat(result).containsExactly(1, 3);
  }

  // Regression: #13795
  @Test
  void removeIgnoresANegativeIndexWithACount() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) remove.execute(new Object[] { new ArrayList<>(List.of(1, 2, 3)), -1L, 2L }, null);
    assertThat(result).containsExactly(1, 2, 3);
  }

  // Regression: #13795
  @Test
  void removeWithANegativeCountRemovesNothing() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) remove.execute(new Object[] { new ArrayList<>(List.of(1, 2, 3)), 1L, -2L }, null);
    assertThat(result).containsExactly(1, 2, 3);
  }

  // Regression: #13795
  @Test
  void theApocNamesStillRefuseAnIndexThatIsNotAWholeNumber() {
    assertThatThrownBy(() -> insert.execute(new Object[] { new ArrayList<>(List.of(1, 2)), 1.5d, 9 }, null))
        .isInstanceOf(CommandSemanticException.class);
    assertThatThrownBy(() -> remove.execute(new Object[] { new ArrayList<>(List.of(1, 2, 3)), 1.5d }, null))
        .isInstanceOf(CommandSemanticException.class);
  }

  // Regression: #13795
  @Test
  void theOwnNamespaceKeepsRefusingAnIndexOutsideTheList() {
    assertThatThrownBy(() -> new CollInsert().execute(new Object[] { new ArrayList<>(List.of(1, 2)), 5L, 9 }, null))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("coll.insert() index 5 is out of range for list of size 2");
    assertThatThrownBy(() -> new CollInsert().execute(new Object[] { new ArrayList<>(List.of(1, 2)), -1L, 9 }, null))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("coll.insert() does not support negative index: -1");
    assertThatThrownBy(() -> new CollRemove().execute(new Object[] { new ArrayList<>(List.of(1, 2, 3)), 5L }, null))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("coll.remove() index 5 is out of range for list of size 3");
    assertThatThrownBy(() -> new CollRemove().execute(new Object[] { new ArrayList<>(List.of(1, 2, 3)), -1L }, null))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("coll.remove() does not support negative index: -1");
  }

  /**
   * The same answers through the openCypher engine, which resolves the apoc. name to its own function instead of stripping the prefix.
   */
  // Regression: #13795
  @Nested
  class ThroughCypher {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/coll-index-bounds");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        final Result row = rs.next();
        return row.getProperty("v");
      }
    }

    @SuppressWarnings("unchecked")
    private List<Object> list(final String query) {
      return (List<Object>) single(query);
    }

    @Test
    void apocInsertAnswersTheListForAnIndexOutsideIt() {
      assertThat(list("RETURN apoc.coll.insert([1, 2], 5, 9) AS v")).containsExactly(1L, 2L);
      assertThat(list("RETURN apoc.coll.insert([1, 2], -1, 9) AS v")).containsExactly(1L, 2L);
      assertThat(list("RETURN apoc.coll.insert([1, 2], 1, 9) AS v")).containsExactly(1L, 9L, 2L);
    }

    @Test
    void apocRemoveAnswersTheListForAnIndexOutsideIt() {
      assertThat(list("RETURN apoc.coll.remove([1, 2, 3], 3) AS v")).containsExactly(1L, 2L, 3L);
      assertThat(list("RETURN apoc.coll.remove([1, 2, 3], -1) AS v")).containsExactly(1L, 2L, 3L);
      assertThat(list("RETURN apoc.coll.remove([1, 2, 3], 1) AS v")).containsExactly(1L, 3L);
      assertThat(list("RETURN apoc.coll.remove(range(1, 5), 7) AS v")).containsExactly(1L, 2L, 3L, 4L, 5L);
    }

    @Test
    void collNamesKeepRefusingAnIndexOutsideTheList() {
      assertThatThrownBy(() -> single("RETURN coll.insert([1, 2], 5, 9) AS v")).hasMessageContaining("out of range");
      assertThatThrownBy(() -> single("RETURN coll.remove([1, 2, 3], 3) AS v")).hasMessageContaining("out of range");
    }
  }

  // Regression: #13795
  @Test
  void theApocNamesAreRegisteredAsTheirOwnFunctions() {
    assertThat(CypherFunctionRegistry.get("apoc.coll.insert")).isInstanceOf(ApocCollInsert.class);
    assertThat(CypherFunctionRegistry.get("apoc.coll.remove")).isInstanceOf(ApocCollRemove.class);
    assertThat(CypherFunctionRegistry.get("coll.insert")).isNotInstanceOf(ApocCollInsert.class);
    assertThat(CypherFunctionRegistry.get("coll.remove")).isNotInstanceOf(ApocCollRemove.class);
  }
}
