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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Pins the corners of {@code percentileCont()} that no test reached: the two ends of the percentile range (1.0 and 0.0 are
 * accepted, and answer the largest and the smallest value) and an interpolation at a point that is not the middle of two values.
 * <p>
 * Found by mutation testing: changing {@code percentile > 1.0} to {@code >= 1.0}, making p = 1.0 answer the first value instead of
 * the last, and interpolating with {@code upper - pos} instead of {@code pos - lower} all survived the 297 tests that exercise the
 * function, because every interpolation in them lands exactly halfway between two values, where the two fractions agree. The
 * expected values are the ones Neo4j 5.26.33 answers for the same statements. The value is compared as a number, so the test does
 * not depend on whether an exact hit is answered as an integer or as a float.
 */
class CypherPercentileContBoundariesTest extends TestHelper {

  @Test
  void aPercentileOfOneAnswersTheLargestValue() {
    assertThat(number("UNWIND [30, 10, 20] AS x RETURN percentileCont(x, 1.0) AS v")).isEqualTo(30.0);
    assertThat(number("UNWIND [1.5, 9.5, 4.5] AS x RETURN percentileCont(x, 1.0) AS v")).isEqualTo(9.5);
  }

  @Test
  void aPercentileOfZeroAnswersTheSmallestValue() {
    assertThat(number("UNWIND [30, 10, 20] AS x RETURN percentileCont(x, 0.0) AS v")).isEqualTo(10.0);
    assertThat(number("UNWIND [1.5, 9.5, 4.5] AS x RETURN percentileCont(x, 0.0) AS v")).isEqualTo(1.5);
  }

  @Test
  void aPercentileCloserToOneValueWeighsItMore() {
    // pos = 0.4 * (3 - 1) = 0.8: 80% of the way from 1 to 2, not 20%
    assertThat(number("UNWIND [1, 2, 3] AS x RETURN percentileCont(x, 0.4) AS v")).isCloseTo(1.8, within(1e-9));
    // pos = 0.1 * 3 = 0.3: 30% of the way from 10 to 20
    assertThat(number("UNWIND [10, 20, 30, 40] AS x RETURN percentileCont(x, 0.1) AS v")).isCloseTo(13.0, within(1e-9));
    // pos = 0.9 * 3 = 2.7: 70% of the way from 30 to 40
    assertThat(number("UNWIND [10, 20, 30, 40] AS x RETURN percentileCont(x, 0.9) AS v")).isCloseTo(37.0, within(1e-9));
  }

  @Test
  void theInputOrderDoesNotMatter() {
    assertThat(number("UNWIND [40, 10, 30, 20] AS x RETURN percentileCont(x, 0.9) AS v")).isCloseTo(37.0, within(1e-9));
  }

  private double number(final String query) {
    try (final ResultSet rs = database.command("opencypher", query)) {
      return ((Number) rs.next().getProperty("v")).doubleValue();
    }
  }
}
