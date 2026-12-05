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

/**
 * Regression test for issue #14088: {@code apoc.coll.sum()} of an empty list answers null, the way the reference
 * implementation answers it.
 * <p>
 * The expected values are the ones the reference implementation answers, measured on the live Neo4j 2025.10.1
 * (Cypher 5.25) with APOC 2025.10.1 before the issue was filed:
 * <ul>
 *   <li>{@code apoc.coll.sum([])} is {@code null}: the sum of no number is no sum</li>
 *   <li>{@code apoc.coll.sum([1, 2, 3])} is {@code 3.0}</li>
 * </ul>
 */
class CollSumOfAnEmptyListIssue14088Test extends TestHelper {

  @Test
  void theSumOfNoNumberIsNoSum() {
    assertThat(single("RETURN apoc.coll.sum([]) AS r")).isNull();
    assertThat(single("RETURN apoc.coll.sum([]) AS r")).isNull();
  }

  @Test
  void aListOfNumbersIsSummed() {
    assertThat(single("RETURN apoc.coll.sum([1, 2, 3]) AS r")).isEqualTo(6.0d);
    assertThat(single("RETURN apoc.coll.sum([1.5, 2.5]) AS r")).isEqualTo(4.0d);
    assertThat(single("RETURN apoc.coll.sum([-1, 1]) AS r")).isEqualTo(0.0d);
  }

  @Test
  void theOtherFunctionsOfTheFamilyAnswerTheSame() {
    assertThat(single("RETURN apoc.coll.avg([]) AS r")).isNull();
    assertThat(single("RETURN apoc.coll.min([]) AS r")).isNull();
    assertThat(single("RETURN apoc.coll.max([]) AS r")).isNull();
    assertThat(single("RETURN apoc.coll.avg([1, 2]) AS r")).isEqualTo(1.5d);
  }

  private Object single(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      assertThat(rs.hasNext()).isTrue();
      return rs.next().getProperty("r");
    }
  }
}
