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
 * Issue #14396: {@code apoc.map.unflatten()} of a key made only of the delimiter failed with an
 * {@code ArrayIndexOutOfBoundsException}. Every part of the key around a delimiter is a level, the empty ones included, as APOC
 * splits it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ApocMapUnflattenDelimiterKeyIssue14396Test extends TestHelper {
  @Test
  void aKeyMadeOfTheDelimiterIsNestedUnderEmptyNames() {
    assertThat(value("RETURN apoc.map.unflatten({`.`: 1}, '.') AS v")).isEqualTo(Map.of("", Map.of("", 1L)));
    assertThat(value("RETURN apoc.map.unflatten({`..`: 1}, '.') AS v")).isEqualTo(Map.of("", Map.of("", Map.of("", 1L))));
    assertThat(value("RETURN apoc.map.unflatten({a: 1}, 'a') AS v")).isEqualTo(Map.of("", Map.of("", 1L)));
  }

  @Test
  void aTrailingDelimiterIsAnEmptyLastLevel() {
    assertThat(value("RETURN apoc.map.unflatten({`a.`: 1}, '.') AS v")).isEqualTo(Map.of("a", Map.of("", 1L)));
  }

  @Test
  void ordinaryKeysAreStillNested() {
    assertThat(value("RETURN apoc.map.unflatten({`a.b`: 1, `a.c`: 2, d: 3}) AS v")).isEqualTo(Map.of("a", Map.of("b", 1L, "c", 2L), "d", 3L));
    assertThat(value("RETURN apoc.map.unflatten({`a/b`: 1}, '/') AS v")).isEqualTo(Map.of("a", Map.of("b", 1L)));
  }

  private Object value(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().getProperty("v");
    }
  }
}
