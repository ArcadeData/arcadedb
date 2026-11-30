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

import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.function.CypherFunctionRegistry;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13795: an index outside the list is ignored by apoc.coll.insert / apoc.coll.remove, as in APOC, instead of raising an error;
 * the ArcadeDB coll.insert / coll.remove keep refusing it (issue #6403).
 * Neo4j 5.26.33 + APOC 5.26.33 answer the list unchanged for such an index.
 */
class Issue13795CollIndexBoundsTest {

  private final CollInsert insert = new ApocCollInsert();
  private final CollRemove remove = new ApocCollRemove();

  @Test
  void insertIgnoresAnIndexPastTheEnd() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) insert.execute(new Object[] { new ArrayList<>(List.of(1, 2)), 5L, 9 }, null);
    assertThat(result).containsExactly(1, 2);
  }

  @Test
  void insertIgnoresAnIndexOnePastTheEnd() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) insert.execute(new Object[] { new ArrayList<>(List.of(1, 2)), 3L, 9 }, null);
    assertThat(result).containsExactly(1, 2);
  }

  @Test
  void insertIgnoresANegativeIndex() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) insert.execute(new Object[] { new ArrayList<>(List.of(1, 2)), -1L, 9 }, null);
    assertThat(result).containsExactly(1, 2);
  }

  @Test
  void insertIgnoresAnIndexInAnEmptyList() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) insert.execute(new Object[] { new ArrayList<>(), 5L, 9 }, null);
    assertThat(result).isEmpty();
  }

  @Test
  void insertStillInsertsInRange() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) insert.execute(new Object[] { new ArrayList<>(List.of(1, 2)), 1L, 9 }, null);
    assertThat(result).containsExactly(1, 9, 2);
  }

  @Test
  void removeIgnoresAnIndexPastTheEnd() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) remove.execute(new Object[] { new ArrayList<>(List.of(1, 2, 3)), 5L }, null);
    assertThat(result).containsExactly(1, 2, 3);
  }

  @Test
  void removeIgnoresAnIndexEqualToTheSize() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) remove.execute(new Object[] { new ArrayList<>(List.of(1, 2, 3)), 3L }, null);
    assertThat(result).containsExactly(1, 2, 3);
  }

  @Test
  void removeIgnoresANegativeIndex() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) remove.execute(new Object[] { new ArrayList<>(List.of(1, 2, 3)), -1L }, null);
    assertThat(result).containsExactly(1, 2, 3);
  }

  @Test
  void removeIgnoresAnIndexInAnEmptyList() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) remove.execute(new Object[] { new ArrayList<>(), 0L }, null);
    assertThat(result).isEmpty();
  }

  @Test
  void removeStillRemovesInRange() {
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) remove.execute(new Object[] { new ArrayList<>(List.of(1, 2, 3)), 1L }, null);
    assertThat(result).containsExactly(1, 3);
  }

  @Test
  void theOwnNamespaceKeepsRefusingAnIndexOutsideTheList() {
    assertThatThrownBy(() -> new CollInsert().execute(new Object[] { new ArrayList<>(List.of(1, 2)), 5L, 9 }, null))
        .isInstanceOf(CommandSemanticException.class);
    assertThatThrownBy(() -> new CollInsert().execute(new Object[] { new ArrayList<>(List.of(1, 2)), -1L, 9 }, null))
        .isInstanceOf(CommandSemanticException.class);
    assertThatThrownBy(() -> new CollRemove().execute(new Object[] { new ArrayList<>(List.of(1, 2, 3)), 5L }, null))
        .isInstanceOf(CommandSemanticException.class);
  }

  @Test
  void theApocNamesAreRegisteredAsTheirOwnFunctions() {
    assertThat(CypherFunctionRegistry.get("apoc.coll.insert")).isInstanceOf(ApocCollInsert.class);
    assertThat(CypherFunctionRegistry.get("apoc.coll.remove")).isInstanceOf(ApocCollRemove.class);
    assertThat(CypherFunctionRegistry.get("coll.insert")).isNotInstanceOf(ApocCollInsert.class);
    assertThat(CypherFunctionRegistry.get("coll.remove")).isNotInstanceOf(ApocCollRemove.class);
  }
}
