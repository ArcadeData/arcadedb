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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14019: {@code <}, {@code <=}, {@code >} and {@code >=} between two maps order the map with fewer entries first, then the sorted keys, then the values with the three-valued
 * rules of the operators, and the map with fewer entries is the smaller whatever its keys. Every answer was read from a live Neo4j 5.26.33.
 */
class CypherMapOrderingComparisonIssue14019Test extends TestHelper {

  static Stream<Arguments> mapsAreOrderedByTheirSortedEntries() {
    return Stream.of(//
        Arguments.of("{a:1} > {a:1}", false), Arguments.of("{a:1} >= {a:1}", true), Arguments.of("{a:1} >= {b:1}", false),
        Arguments.of("{a:1} < {b:1}", true), Arguments.of("{a:2} < {b:1}", true), Arguments.of("{b:1} > {a:2}", true),
        Arguments.of("{a:1,b:1} < {a:1,b:2}", true), Arguments.of("{a:'x'} < {a:'y'}", true), Arguments.of("{a:[1]} < {a:[2]}", true),
        Arguments.of("{a:{b:1}} < {a:{b:2}}", true), Arguments.of("{a:{b:1}} > {a:{c:0}}", false), Arguments.of("{} < {}", false),
        Arguments.of("{} >= {}", true), Arguments.of("{a:1} > {}", true), Arguments.of("{} <= {a:1}", true),
        Arguments.of("{a:true} < {a:false}", false), Arguments.of("{a:1.5} < {a:2}", true), Arguments.of("{a:1,b:2} > {a:1}", true),
        Arguments.of("{b:1, a:2} < {a:3, b:0}", true), Arguments.of("[{a:1}] < [{a:2}]", true),
        // The size decides first, then the keys, then the values
        Arguments.of("{z:9} < {a:1,b:2}", true), Arguments.of("{a:1,b:2} < {z:9}", false), Arguments.of("{a:1} < {a:null,b:2}", true),
        Arguments.of("{} < {a:null}", true), Arguments.of("{a:2,b:1} < {a:1,c:0}", true), Arguments.of("{a:2,b:1} > {a:1,c:0}", false),
        Arguments.of("{a:null,b:1} < {a:1,c:0}", true), Arguments.of("{a:'x',b:1} < {a:1,c:0}", true),
        Arguments.of("{a:1,c:0} > {a:1,b:'x'}", true), Arguments.of("{a:1} < {b:null}", true), Arguments.of("{a:1, b:null} < {a:2, c:1}", true),
        Arguments.of("{a:1, b:(0.0/0.0)} < {a:2, b:1}", true));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource
  void mapsAreOrderedByTheirSortedEntries(final String expression, final boolean expected) {
    assertThat(value(expression)).isEqualTo(expected);
  }

  // An unknown value, a NaN or two values of two types where the keys are the same leave the order unknown
  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = { "{a:'x'} < {a:1}", "{a:1} < {a:null}", "{a:null} >= {a:null}", "{a:null,b:1} < {a:1,b:2}",
      "{a:(0.0/0.0)} < {a:1}", "{a:1} >= {a:(0.0/0.0)}", "{a:{b:(0.0/0.0)}} > {a:{b:1}}", "[{a:null}] < [{a:1}]",
      // Points nested in a map keep the point rule: no order under < and >
      "{a:point({x:1,y:2})} < {a:point({x:1,y:3})}", "{a:point({x:1,y:2})} >= {a:point({x:1,y:3})}" })
  void anUnknownOrIncomparableValueMakesTheOrderingNull(final String expression) {
    assertThat(value(expression)).isNull();
  }

  // A Java parameter map may hold two keys of one text (1 and '1'): they must stay two entries, never one, nor make the comparison throw
  @Test
  void twoKeysOfOneTextStayTwoEntries() {
    final Map<Object, Object> mixed = new LinkedHashMap<>();
    mixed.put(1, 1);
    mixed.put("1", 1);
    try (final ResultSet rs = database.query("opencypher", "RETURN $a > $b AS gt, $b < $a AS lt",
        Map.of("a", Map.of("1", 1, "2", 1), "b", mixed))) {
      final Result row = rs.next();
      assertThat(row.<Object>getProperty("gt")).isEqualTo(true);
      assertThat(row.<Object>getProperty("lt")).isEqualTo(true);
    }
  }

  private Object value(final String expression) {
    try (final ResultSet rs = database.command("opencypher", "RETURN " + expression + " AS v", Map.of())) {
      return rs.next().getProperty("v");
    }
  }
}
