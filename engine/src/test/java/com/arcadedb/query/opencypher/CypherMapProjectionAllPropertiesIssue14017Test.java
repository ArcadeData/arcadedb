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

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14017: in a map projection {@code .*} is applied before the other items, wherever it is written, so an explicit entry written before it is kept and a selector
 * or entry after it overrides it. The null handling and the null receiver of the projection are pinned too (a mutation batch on MapProjectionExpression found them
 * unpinned). Every answer was read from a live Neo4j 5.26.33.
 */
class CypherMapProjectionAllPropertiesIssue14017Test extends TestHelper {
  @Test
  void allPropertiesIsAppliedFirstWhereverItIsWritten() {
    assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {.*, a: 9} AS v")).isEqualTo(map("a", 9L, "b", 2L));
    assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {a: 9, .*} AS v")).isEqualTo(map("a", 9L, "b", 2L));
    assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {a: 9, .*, .b} AS v")).isEqualTo(map("a", 9L, "b", 2L));
    assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {a: null, .*} AS v")).isEqualTo(map("a", null, "b", 2L));
    assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {k: n.a + 1, .*} AS v")).isEqualTo(map("k", 2L, "a", 1L, "b", 2L));
    assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {.*, .a} AS v")).isEqualTo(map("a", 1L, "b", 2L));
    // a repeated .* is still applied once, first: the entry written between the two is kept
    assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {.*, a: 9, .*} AS v")).isEqualTo(map("a", 9L, "b", 2L));
  }

  @Test
  void aSelectorAndAnExplicitEntryOverrideEachOtherInTheOrderWritten() {
    assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {a: 9, .a} AS v")).isEqualTo(map("a", 1L));
    assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {.a, a: 9} AS v")).isEqualTo(map("a", 9L));
    assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {.*, a: 9, .a} AS v")).isEqualTo(map("a", 1L, "b", 2L));
    assertThat(value("CREATE (n:MPX {a:1, b:2}) RETURN n {a: 9, a: 8} AS v")).isEqualTo(map("a", 8L));
  }

  @Test
  void aMissingPropertyAndANullValueAreKeptAsNullEntries() {
    assertThat(value("CREATE (n:MPX {a:1}) RETURN n {.missing} AS v")).isEqualTo(map("missing", null));
    assertThat(value("CREATE (n:MPX {a:1}) RETURN n {.a, .missing} AS v")).isEqualTo(map("a", 1L, "missing", null));
    assertThat(value("CREATE (n:MPX {a:1}) RETURN n {k: null} AS v")).isEqualTo(map("k", null));
    assertThat(value("CREATE (n:MPX {a:1}) RETURN n {.a, k: null, j: 2} AS v")).isEqualTo(map("a", 1L, "j", 2L, "k", null));
    assertThat(value("WITH {a:1} AS m RETURN m {.zz} AS v")).isEqualTo(map("zz", null));
  }

  @Test
  void aNullReceiverIsNullAndAnEmptyProjectionIsAnEmptyMap() {
    assertThat(value("WITH null AS n RETURN n {.a} AS v")).isNull();
    assertThat(value("WITH null AS n RETURN n {} AS v")).isNull();
    assertThat(value("CREATE (n:MPX {a:1}) RETURN n {} AS v")).isEqualTo(Map.of());
    assertThat(value("CREATE (n:MPX {a:1, b:'x'}) RETURN n {.a} AS v")).isEqualTo(map("a", 1L));
  }

  private static Map<String, Object> map(final Object... keysAndValues) {
    final Map<String, Object> map = new HashMap<>();
    for (int i = 0; i < keysAndValues.length; i += 2)
      map.put((String) keysAndValues[i], keysAndValues[i + 1]);
    return map;
  }

  private Object value(final String query) {
    try (final ResultSet rs = database.command("opencypher", query, Map.of())) {
      final Object value = rs.next().getProperty("v");
      if (value instanceof Map<?, ?> m) {
        final Map<String, Object> result = new HashMap<>();
        m.forEach((k, v) -> result.put((String) k, v instanceof Integer i ? (Object) i.longValue() : v));
        return result;
      }
      return value;
    }
  }
}
