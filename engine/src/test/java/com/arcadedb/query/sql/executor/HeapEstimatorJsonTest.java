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
package com.arcadedb.query.sql.executor;

import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The heap estimate of the JSON tree of a response: every value is counted, whatever its depth, so a response of a few large rows
 * is charged for what it holds and not as a handful of objects.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class HeapEstimatorJsonTest {
  @Test
  void aStringIsCountedByItsLength() {
    final long small = HeapEstimator.estimateJson(new JSONObject().put("p", "x"));
    final long large = HeapEstimator.estimateJson(new JSONObject().put("p", "x".repeat(100_000)));

    assertThat(large - small).isEqualTo(99_999L);
  }

  @Test
  void everyElementOfAnArrayIsCounted() {
    final JSONArray numbers = new JSONArray();
    for (int i = 0; i < 1_000; i++)
      numbers.put(i);

    // a slot, the wrapper of the number and the number itself, for each of them
    assertThat(HeapEstimator.estimateJson(numbers)).isGreaterThanOrEqualTo(1_000L * (HeapEstimator.REFERENCE_BYTES + 16 + 24));
  }

  @Test
  void aValueNestedDeepInsideTheTreeIsCounted() {
    final JSONObject row = new JSONObject().put("level1",
        new JSONObject().put("level2", new JSONArray().put(new JSONObject().put("level3", "x".repeat(50_000)))));

    assertThat(HeapEstimator.estimateJson(row)).isGreaterThan(50_000L);
  }

  @Test
  void aTreeNestedBeyondTheWalkedDepthIsEstimatedWithoutRecursingThrough() {
    JSONArray nested = new JSONArray().put("leaf");
    for (int i = 0; i < 600; i++)
      nested = new JSONArray().put(nested);

    assertThat(HeapEstimator.estimateJson(nested)).isPositive();
  }

  @Test
  void nullsAndBooleansCostNoMoreThanTheirSlot() {
    final JSONObject row = new JSONObject().put("flag", true).put("none", JSONObject.NULL);

    assertThat(HeapEstimator.estimateJson(row)).isLessThan(500L);
  }
}
