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

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13803: the apoc.coll containment and counting functions answer the values APOC 5.26.33
 * answers (verified live against Neo4j 5.26.33 + APOC 5.26.33).
 */
class Issue13803CollContainmentTest {

  private final CollContains contains = new CollContains();
  private final CollContainsAll containsAll = new CollContainsAll();
  private final CollContainsDuplicates containsDuplicates = new CollContainsDuplicates();
  private final CollDuplicates duplicates = new CollDuplicates();
  private final CollDuplicatesWithCount duplicatesWithCount = new CollDuplicatesWithCount();
  private final CollOccurrences occurrences = new CollOccurrences();

  private static List<Object> list(final Object... items) {
    final List<Object> result = new ArrayList<>();
    for (final Object item : items)
      result.add(item);
    return result;
  }

  @Test
  void containsFindsTheValue() {
    assertThat(contains.execute(new Object[] { list(1, 2), 2 }, null)).isEqualTo(true);
    assertThat(contains.execute(new Object[] { list(1, 2), 9 }, null)).isEqualTo(false);
    assertThat(contains.execute(new Object[] { list(), 1 }, null)).isEqualTo(false);
  }

  @Test
  void containsComparesTheValuesTheWayCypherDoes() {
    assertThat(contains.execute(new Object[] { list(1, 2), 1.0 }, null)).isEqualTo(true);
    assertThat(contains.execute(new Object[] { list(1, 2), "1" }, null)).isEqualTo(false);
  }

  @Test
  void containsNeverFindsANullValue() {
    assertThat(contains.execute(new Object[] { list((Object) null), null }, null)).isEqualTo(false);
  }

  @Test
  void containsAllNeedsEveryValue() {
    assertThat(containsAll.execute(new Object[] { list(1, 2), list(1) }, null)).isEqualTo(true);
    assertThat(containsAll.execute(new Object[] { list(1, 2), list(1, 9) }, null)).isEqualTo(false);
    assertThat(containsAll.execute(new Object[] { list(1, 2), list() }, null)).isEqualTo(true);
    assertThat(containsAll.execute(new Object[] { list(), list() }, null)).isEqualTo(false);
    assertThat(containsAll.execute(new Object[] { list(), list(1) }, null)).isEqualTo(false);
  }

  @Test
  void containsDuplicatesTellsWhetherAValueIsHeldTwice() {
    assertThat(containsDuplicates.execute(new Object[] { list(1, 1) }, null)).isEqualTo(true);
    assertThat(containsDuplicates.execute(new Object[] { list(1, 2) }, null)).isEqualTo(false);
    assertThat(containsDuplicates.execute(new Object[] { list() }, null)).isEqualTo(false);
  }

  @Test
  void duplicatesAnswersTheValuesHeldTwice() {
    @SuppressWarnings("unchecked")
    final List<Object> twice = (List<Object>) duplicates.execute(new Object[] { list(1, 1, 2, 2, 3) }, null);
    assertThat(twice).containsExactly(1, 2);
    @SuppressWarnings("unchecked")
    final List<Object> letters = (List<Object>) duplicates.execute(new Object[] { list("b", "b", "a") }, null);
    assertThat(letters).containsExactly("b");
    @SuppressWarnings("unchecked")
    final List<Object> once = (List<Object>) duplicates.execute(new Object[] { list(1, 2) }, null);
    assertThat(once).isEmpty();
  }

  @Test
  void duplicatesWithCountAnswersTheValuesAndTheirCounts() {
    @SuppressWarnings("unchecked")
    final List<Map<String, Object>> result = (List<Map<String, Object>>) duplicatesWithCount.execute(
        new Object[] { list(1, 1, 2, 2, 3) }, null);
    assertThat(result).hasSize(2);
    assertThat(result.get(0)).containsEntry("item", 1).containsEntry("count", 2L);
    assertThat(result.get(1)).containsEntry("item", 2).containsEntry("count", 2L);
  }

  @Test
  void occurrencesCountsTheValue() {
    assertThat(occurrences.execute(new Object[] { list(1, 1, 2), 1 }, null)).isEqualTo(2L);
    assertThat(occurrences.execute(new Object[] { list(1, 1, 2), 9 }, null)).isEqualTo(0L);
    assertThat(occurrences.execute(new Object[] { list(1, 1, 2), 1.0 }, null)).isEqualTo(2L);
    assertThat(occurrences.execute(new Object[] { list((Object) null, null), null }, null)).isEqualTo(0L);
  }
}
