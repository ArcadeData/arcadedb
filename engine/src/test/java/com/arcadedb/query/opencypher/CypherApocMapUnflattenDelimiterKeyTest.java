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
 * apoc.map.unflatten() of a key that consists only of the delimiter: {@code String.split} answers an empty array, which the nesting
 * loop read at index -1 (ArrayIndexOutOfBoundsException, HTTP 500 for the caller's own key). The key is its own name.
 */
class CypherApocMapUnflattenDelimiterKeyTest extends TestHelper {

  @Test
  void aKeyMadeOfTheDelimiterIsKeptAsItIs() {
    assertThat(unflatten("{`.`: 1}", "'.'")).isEqualTo(Map.of("." , 1L));
    assertThat(unflatten("{`..`: 1}", "'.'")).isEqualTo(Map.of("..", 1L));
    assertThat(unflatten("{a: 1}", "'a'")).isEqualTo(Map.of("a", 1L));
    assertThat(unflatten("{`.`: null}", "'.'")).isEqualTo(java.util.Collections.singletonMap(".", null));
  }

  @Test
  void otherKeysStillNest() {
    assertThat(unflatten("{`a.b`: 1, `a.c`: 2, d: 3}", "'.'")).isEqualTo(Map.of("a", Map.of("b", 1L, "c", 2L), "d", 3L));
    assertThat(unflatten("{`a.`: 1}", "'.'")).isEqualTo(Map.of("a", 1L));
  }

  private Object unflatten(final String map, final String delimiter) {
    try (final ResultSet rs = database.query("opencypher", "RETURN apoc.map.unflatten(" + map + ", " + delimiter + ") AS v")) {
      return rs.next().getProperty("v");
    }
  }
}
