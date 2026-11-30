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

import com.arcadedb.function.CypherFunctionRegistry;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13797: apoc.coll.sum of an empty list is null, as APOC answers it and as apoc.coll.avg / apoc.coll.max / apoc.coll.min
 * already answer it; the ArcadeDB coll.sum keeps its 0.0.
 */
class Issue13797CollSumEmptyTest {

  private final CollSum fn = new ApocCollSum();

  @Test
  void emptyListAnswersNull() {
    assertThat(fn.execute(new Object[] { new ArrayList<>() }, null)).isNull();
  }

  @Test
  void listOfNumbersAnswersTheirSum() {
    assertThat(fn.execute(new Object[] { new ArrayList<>(List.of(1, 2)) }, null)).isEqualTo(3.0);
  }

  @Test
  void listOfDoublesAnswersTheirSum() {
    assertThat(fn.execute(new Object[] { new ArrayList<>(List.of(1.5, 2.5)) }, null)).isEqualTo(4.0);
  }

  @Test
  void nullListAnswersNull() {
    assertThat(fn.execute(new Object[] { null }, null)).isNull();
  }

  @Test
  void theOwnNamespaceKeepsItsZero() {
    assertThat(new CollSum().execute(new Object[] { new ArrayList<>() }, null)).isEqualTo(0.0);
  }

  @Test
  void theApocNameIsItsOwnFunction() {
    assertThat(CypherFunctionRegistry.get("apoc.coll.sum")).isInstanceOf(ApocCollSum.class);
    assertThat(CypherFunctionRegistry.get("coll.sum")).isNotInstanceOf(ApocCollSum.class);
  }
}
