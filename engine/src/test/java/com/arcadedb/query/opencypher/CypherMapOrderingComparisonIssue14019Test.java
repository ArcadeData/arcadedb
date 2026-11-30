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
 * Issue #14019: {@code <}, {@code <=}, {@code >} and {@code >=} between two maps order the map with fewer entries first, then the sorted keys, then the values with the three-valued
 * rules of the operators, and the map with fewer entries is the smaller whatever its keys. Every answer was read from a live Neo4j 5.26.33.
 */
class CypherMapOrderingComparisonIssue14019Test extends TestHelper {
  @Test
  void mapsAreOrderedByTheirSortedEntries() {
    final Object[][] rows = { { "{a:1} > {a:1}", false }, { "{a:1} >= {a:1}", true }, { "{a:1} >= {b:1}", false }, { "{a:1} < {b:1}", true },
        { "{a:2} < {b:1}", true }, { "{b:1} > {a:2}", true }, { "{a:1,b:1} < {a:1,b:2}", true }, { "{a:'x'} < {a:'y'}", true }, { "{a:[1]} < {a:[2]}", true },
        { "{a:{b:1}} < {a:{b:2}}", true }, { "{} < {}", false }, { "{} >= {}", true }, { "{a:1} > {}", true }, { "{} <= {a:1}", true }, { "{a:true} < {a:false}", false },
        { "{a:1.5} < {a:2}", true }, { "{a:1,b:2} > {a:1}", true }, { "{b:1, a:2} < {a:3, b:0}", true }, { "[{a:1}] < [{a:2}]", true } };
    for (final Object[] row : rows)
      assertThat(value((String) row[0])).as((String) row[0]).isEqualTo(row[1]);
  }

  @Test
  void anUnknownOrIncomparableValueMakesTheOrderingNull() {
    assertThat(value("{a:'x'} < {a:1}")).isNull();
    assertThat(value("{a:1} < {a:null}")).isNull();
    assertThat(value("{a:null} >= {a:null}")).isNull();
    assertThat(value("{a:null,b:1} < {a:1,b:2}")).isNull();
  }

  @Test
  void theSizeDecidesFirstThenTheKeysThenTheValues() {
    final Object[][] rows = { { "{z:9} < {a:1,b:2}", true }, { "{a:1,b:2} < {z:9}", false }, { "{a:1} < {a:null,b:2}", true }, { "{} < {a:null}", true },
        { "{a:2,b:1} < {a:1,c:0}", true }, { "{a:2,b:1} > {a:1,c:0}", false }, { "{a:null,b:1} < {a:1,c:0}", true }, { "{a:'x',b:1} < {a:1,c:0}", true },
        { "{a:1,c:0} > {a:1,b:'x'}", true }, { "{a:1} < {b:null}", true }, { "{a:1, b:null} < {a:2, c:1}", true } };
    for (final Object[] row : rows)
      assertThat(value((String) row[0])).as((String) row[0]).isEqualTo(row[1]);
  }

  private Object value(final String expression) {
    try (final ResultSet rs = database.command("opencypher", "RETURN " + expression + " AS v", Map.of())) {
      return rs.next().getProperty("v");
    }
  }
}
