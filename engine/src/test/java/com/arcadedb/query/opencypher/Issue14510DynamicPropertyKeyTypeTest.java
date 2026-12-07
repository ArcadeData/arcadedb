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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14510
 * <p>
 * A computed property key ({@code n[key]}) that is not a string is refused by SET, MERGE ... SET and REMOVE, as Neo4j refuses
 * it and as reading {@code n[key]} does. It used to name a property after the key's {@code toString()}: {@code 3} wrote "3".
 */
class Issue14510DynamicPropertyKeyTypeTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "CREATE (:A {k: 1, p: 2})").close());
  }

  @ParameterizedTest
  @ValueSource(strings = { "3", "true", "1.5", "[1, 2]", "{a: 1}" })
  void setRefusesAKeyThatIsNotAString(final String key) {
    assertThatThrownBy(() -> command("MATCH (n:A) WITH n, " + key + " AS key SET n[key] = 5"))
        .hasStackTraceContaining("property key must be given as String");
    assertThat(properties()).isEqualTo(Map.of("k", 1, "p", 2));
  }

  @Test
  void mergeSetRefusesAKeyThatIsNotAString() {
    assertThatThrownBy(() -> command("MERGE (n:A {k: 1}) ON MATCH SET n[3] = 5"))
        .hasStackTraceContaining("property key must be given as String");
    assertThat(properties()).isEqualTo(Map.of("k", 1, "p", 2));
  }

  @Test
  void removeRefusesAKeyThatIsNotAString() {
    assertThatThrownBy(() -> command("MATCH (n:A) REMOVE n[3]")).hasStackTraceContaining("property key must be given as String");
    assertThat(properties()).isEqualTo(Map.of("k", 1, "p", 2));
  }

  @Test
  void aStringKeyAndANullKeyKeepWorking() {
    command("MATCH (n:A) WITH n, 'q' AS key SET n[key] = 7");
    command("MATCH (n:A) WITH n, null AS key SET n[key] = 8");
    command("MATCH (n:A) WITH n, 'p' AS key REMOVE n[key]");
    command("MATCH (n:A) REMOVE n[null]");
    assertThat(properties()).isEqualTo(Map.of("k", 1, "q", 7L));
  }

  private void command(final String cypher) {
    database.transaction(() -> database.command("opencypher", cypher).close());
  }

  private Map<String, Object> properties() {
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:A) RETURN properties(n) AS p")) {
      return rs.next().getProperty("p");
    }
  }
}
