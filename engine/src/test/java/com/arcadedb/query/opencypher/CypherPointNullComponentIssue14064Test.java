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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14064: point() of a map that holds a null value under any key is null, before any other check, as in Neo4j 5.26.33 (every map below was run there as a parameter).
 */
class CypherPointNullComponentIssue14064Test extends TestHelper {
  @Test
  void aNullUnderAnyKeyMakesThePointNull() {
    final List<Map<String, Object>> maps = List.of(map("x", 1, "y", 2, "z", null), map("x", 1, "y", 2, "crs", null), map("x", 1, "y", 2, "srid", null),
        map("x", 1, "y", 2, "z", 3, "crs", null), map("x", 1, "y", 2, "z", 3, "srid", null), map("x", 1, "y", 2, "foo", null), map("x", 1, "y", 2, "crs", "bogus", "z", null),
        map("x", 1, "y", 2, "srid", 4326, "z", null), map("longitude", 1, "latitude", 2, "height", null), map("longitude", 1, "latitude", 2, "z", null),
        map("longitude", 1, "latitude", 2, "crs", "wgs-84", "height", null), map("x", null, "y", "a"), map("longitude", "a", "latitude", null),
        map("x", 1, "y", 2, "crs", 5, "z", null), map("x", null), map("x", 1, "y", null, "crs", "bogus"));
    for (final Map<String, Object> m : maps)
      assertThat(point(m)).as(m.toString()).isNull();
  }

  @Test
  void aMapWithoutANullStaysAPoint() {
    for (final Map<String, Object> m : List.<Map<String, Object>>of(map("x", 1, "y", 2), map("x", 1, "y", 2, "z", 3), map("longitude", 1, "latitude", 2),
        map("x", 1, "y", 2, "crs", "cartesian"), map("x", 1, "y", 2, "foo", 3)))
      assertThat(point(m)).as(m.toString()).isNotNull();
  }

  private Object point(final Map<String, Object> m) {
    try (final ResultSet rs = database.command("opencypher", "RETURN point($m) AS v", Map.of("m", m))) {
      return rs.next().getProperty("v");
    }
  }

  private static Map<String, Object> map(final Object... keysAndValues) {
    final Map<String, Object> map = new LinkedHashMap<>();
    for (int i = 0; i < keysAndValues.length; i += 2)
      map.put((String) keysAndValues[i], keysAndValues[i + 1]);
    return map;
  }
}
