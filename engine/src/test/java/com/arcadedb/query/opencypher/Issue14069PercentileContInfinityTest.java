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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14069: {@code percentileCont()} interpolated as {@code lower + fraction * (upper - lower)}, which is {@code NaN} when the
 * two neighbours are the same infinity ({@code inf - inf}) or when the lower one is {@code -Infinity}
 * ({@code -inf + inf}). Neo4j answers the infinity there, and {@code NaN} only between {@code -Infinity} and {@code +Infinity}.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14069PercentileContInfinityTest extends TestHelper {

  @Test
  void betweenTwoEqualInfinitiesAnswersTheInfinity() {
    assertThat(single("UNWIND [1/0.0, 1/0.0] AS x RETURN percentileCont(x, 0.5) AS v")).isEqualTo(Double.POSITIVE_INFINITY);
    assertThat(single("UNWIND [-1/0.0, -1/0.0] AS x RETURN percentileCont(x, 0.5) AS v")).isEqualTo(Double.NEGATIVE_INFINITY);
  }

  @Test
  void nextToANegativeInfinityAnswersTheInfinity() {
    assertThat(single("UNWIND [-1/0.0, 5.0] AS x RETURN percentileCont(x, 0.5) AS v")).isEqualTo(Double.NEGATIVE_INFINITY);
    assertThat(single("UNWIND [-1/0.0, 1.0, 2.0] AS x RETURN percentileCont(x, 0.25) AS v")).isEqualTo(Double.NEGATIVE_INFINITY);
  }

  @Test
  void nextToAPositiveInfinityStillAnswersTheInfinity() {
    assertThat(single("UNWIND [5.0, 1/0.0] AS x RETURN percentileCont(x, 0.5) AS v")).isEqualTo(Double.POSITIVE_INFINITY);
    assertThat(single("UNWIND [1.0, 2.0, 1/0.0] AS x RETURN percentileCont(x, 0.75) AS v")).isEqualTo(Double.POSITIVE_INFINITY);
  }

  @Test
  void betweenOppositeInfinitiesIsStillNaN() {
    assertThat(single("UNWIND [-1/0.0, 1/0.0] AS x RETURN percentileCont(x, 0.5) AS v")).isEqualTo(Double.NaN);
  }

  @Test
  void finiteValuesStillInterpolate() {
    assertThat(single("UNWIND [1.0, 2.0, 4.0] AS x RETURN percentileCont(x, 0.75) AS v")).isEqualTo(3.0);
    assertThat(single("UNWIND [1, 2, 3, 4] AS x RETURN percentileCont(x, 0.5) AS v")).isEqualTo(2.5);
    assertThat(single("UNWIND [0.1, 0.2, 0.3] AS x RETURN percentileCont(x, 0.3) AS v")).isEqualTo(0.1 + 0.6 * (0.2 - 0.1));
  }

  private Object single(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      assertThat(rs.hasNext()).as("no row for: %s", query).isTrue();
      return rs.next().getProperty("v");
    }
  }
}
