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

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13814: a null value is never found, as APOC answers it: the index of a value that is
 * not in the list, not null.
 */
class Issue13814CollIndexOfNullTest {

  private final CollIndexOf fn = new CollIndexOf();

  @Test
  void aNullValueIsNotFound() {
    assertThat(fn.execute(new Object[] { new ArrayList<>(List.of(1, 2, 3)), null }, null)).isEqualTo(-1L);
  }

  @Test
  void aNullValueIsNotFoundInAListThatHoldsOne() {
    final List<Object> withNull = new ArrayList<>();
    withNull.add(null);
    assertThat(fn.execute(new Object[] { withNull, null }, null)).isEqualTo(-1L);
  }

  @Test
  void aValueThatIsNotThereAnswersMinusOne() {
    assertThat(fn.execute(new Object[] { new ArrayList<>(List.of(1, 2)), 9 }, null)).isEqualTo(-1L);
  }

  @Test
  void aValueThatIsThereAnswersItsIndex() {
    assertThat(fn.execute(new Object[] { new ArrayList<>(List.of(1, 2)), 2 }, null)).isEqualTo(1L);
  }

  @Test
  void nullListReturnsNull() {
    assertThat(fn.execute(new Object[] { null, 1 }, null)).isNull();
  }
}
