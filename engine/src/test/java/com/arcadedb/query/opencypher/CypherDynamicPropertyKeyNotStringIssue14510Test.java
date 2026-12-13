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
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14510: {@code SET n[key] = v} with a key that is not a string stored a property named after {@code key.toString()}, and
 * {@code REMOVE n[key]} ignored it. Neo4j refuses both: a property key must be given as a string.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherDynamicPropertyKeyNotStringIssue14510Test extends TestHelper {
  @BeforeEach
  void createNode() {
    database.transaction(() -> database.command("opencypher", "CREATE (:A {k: 1})"));
  }

  @Test
  void setRefusesAKeyThatIsNotAString() {
    for (final String key : new String[] { "3", "true", "[1, 2]", "1.5" }) {
      final String query = "MATCH (n:A) WITH n, " + key + " AS key SET n[key] = 5";
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", query))).as(query)//
          .isInstanceOf(TypeMismatchException.class)//
          .hasMessageContaining("property key must be given as String");
    }
    assertThat(propertyNames()).containsExactly("k");
  }

  @Test
  void mergeOnMatchSetRefusesAKeyThatIsNotAString() {
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "MERGE (n:A {k: 1}) ON MATCH SET n[3] = 5")))//
        .isInstanceOf(TypeMismatchException.class);
    assertThat(propertyNames()).containsExactly("k");
  }

  @Test
  void removeRefusesAKeyThatIsNotAString() {
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "MATCH (n:A) REMOVE n[3]")))//
        .isInstanceOf(TypeMismatchException.class);
  }

  @Test
  void aStringOrNullKeyIsStillAccepted() {
    database.transaction(() -> database.command("opencypher", "MATCH (n:A) WITH n, 'm' AS key SET n[key] = 5"));
    database.transaction(() -> database.command("opencypher", "MATCH (n:A) WITH n, null AS key REMOVE n[key]"));
    assertThat(propertyNames()).containsExactlyInAnyOrder("k", "m");
    database.transaction(() -> database.command("opencypher", "MATCH (n:A) WITH n, 'm' AS key REMOVE n[key]"));
    assertThat(propertyNames()).containsExactly("k");
  }

  private Set<String> propertyNames() {
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:A) RETURN properties(n) AS p")) {
      return rs.next().<Map<String, Object>>getProperty("p").keySet();
    }
  }
}
