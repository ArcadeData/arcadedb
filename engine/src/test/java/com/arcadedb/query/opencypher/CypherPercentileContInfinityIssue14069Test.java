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

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14069: percentileCont() between infinite values answers the infinity, as in Neo4j 5.26.33 (every case was run there), not the NaN of {@code inf - inf}; the finite answers
 * are unchanged.
 */
class CypherPercentileContInfinityIssue14069Test extends TestHelper {
  private static final String I = "1/0.0";
  private static final String M = "-1/0.0";

  @Test
  void anInfinityNextToTheSameInfinityOrAFiniteValueIsTheInfinity() {
    final Object[][] rows = { { "[" + I + ", " + I + "]", "0.5", Double.POSITIVE_INFINITY }, { "[" + M + ", " + M + "]", "0.25", Double.NEGATIVE_INFINITY },
        { "[" + M + ", 5.0]", "0.5", Double.NEGATIVE_INFINITY }, { "[" + M + ", 5.0]", "0.75", Double.NEGATIVE_INFINITY }, { "[" + M + ", 1.0, 2.0]", "0.25", Double.NEGATIVE_INFINITY },
        { "[" + M + ", " + M + ", " + I + "]", "0.25", Double.NEGATIVE_INFINITY }, { "[" + M + ", " + I + ", " + I + "]", "0.75", Double.POSITIVE_INFINITY },
        { "[" + I + ", " + I + ", " + I + ", " + I + "]", "0.9", Double.POSITIVE_INFINITY }, { "[1.0, 2.0, " + I + "]", "0.75", Double.POSITIVE_INFINITY },
        { "[5.0, " + I + "]", "0.5", Double.POSITIVE_INFINITY } };
    for (final Object[] row : rows)
      assertThat(percentile((String) row[0], (String) row[1])).as(row[0] + " at " + row[1]).isEqualTo(row[2]);
  }

  @Test
  void finiteAnswersAndTheNaNOfOppositeInfinitiesAreUnchanged() {
    assertThat(percentile("[1.0, 2.0, 4.0]", "0.75")).isEqualTo(3.0);
    assertThat(percentile("[1.0, 3.0]", "0.5")).isEqualTo(2.0);
    assertThat(percentile("[0.1, 0.2]", "0.5")).isEqualTo(0.15000000000000002);
    assertThat((Double) percentile("[" + M + ", " + I + "]", "0.5")).isNaN();
  }

  private Object percentile(final String values, final String p) {
    try (final ResultSet rs = database.command("opencypher", "UNWIND " + values + " AS x RETURN percentileCont(x, " + p + ") AS v", Map.of())) {
      return rs.next().getProperty("v");
    }
  }
}
