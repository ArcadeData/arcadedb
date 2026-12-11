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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13832: {@code percentileCont()} and {@code percentileDisc()} kept a value only {@code if (value instanceof Number)} and
 * ignored the rest, so a string, a boolean or a list among the values was dropped and the answer was a number computed from the
 * other values, or null. Neo4j 5.26 raises a type error for a value that is not a number and skips a null; {@code sum()} and
 * {@code avg()} were made to do the same by issue #5799.
 */
class Issue13832PercentileNonNumericTest extends TestHelper {

  @Test
  void aStringAmongTheValuesIsATypeError() {
    assertThatThrownBy(() -> single("UNWIND [1, 'a', 3] AS x RETURN percentileCont(x, 0.5) AS v"))
        .isInstanceOf(TypeMismatchException.class);
    assertThatThrownBy(() -> single("UNWIND [1, 'a', 3] AS x RETURN percentileDisc(x, 0.5) AS v"))
        .isInstanceOf(TypeMismatchException.class);
  }

  @Test
  void aBooleanOrAListAmongTheValuesIsATypeError() {
    assertThatThrownBy(() -> single("UNWIND [1, true, 3] AS x RETURN percentileCont(x, 0.5) AS v"))
        .isInstanceOf(TypeMismatchException.class);
    assertThatThrownBy(() -> single("UNWIND [1, [2], 3] AS x RETURN percentileDisc(x, 0.5) AS v"))
        .isInstanceOf(TypeMismatchException.class);
  }

  @Test
  void aStoredNonNumericPropertyIsATypeErrorNotNull() {
    database.command("opencypher", "CREATE (:Issue13832 {s: 'abc', b: true})");

    assertThatThrownBy(() -> single("MATCH (x:Issue13832) RETURN percentileCont(x.s, 0.5) AS v"))
        .isInstanceOf(TypeMismatchException.class);
    assertThatThrownBy(() -> single("MATCH (x:Issue13832) RETURN percentileDisc(x.b, 0.5) AS v"))
        .isInstanceOf(TypeMismatchException.class);
  }

  @Test
  void aNullIsStillSkipped() {
    assertThat(single("UNWIND [1, null, 3] AS x RETURN percentileCont(x, 0.5) AS v")).isEqualTo(2.0);
    assertThat(single("UNWIND [1, null, 3] AS x RETURN percentileDisc(x, 0.5) AS v")).isEqualTo(1L);
    assertThat(single("UNWIND [null, null] AS x RETURN percentileCont(x, 0.5) AS v")).isNull();
  }

  @Test
  void numbersOfEveryKindKeepAnswering() {
    assertThat(single("UNWIND [1, 2, 3, 4] AS x RETURN percentileCont(x, 0.5) AS v")).isEqualTo(2.5);
    assertThat(single("UNWIND [1.5, 2.5, 3.5] AS x RETURN percentileDisc(x, 0.5) AS v")).isEqualTo(2.5);
    assertThat(single("UNWIND [3, 1, 2] AS x RETURN percentileDisc(x, 0.5) AS v")).isEqualTo(2L);
  }

  private Object single(final String query) {
    try (final ResultSet rs = database.command("opencypher", query)) {
      return rs.next().getProperty("v");
    }
  }
}
