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
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13844: a MERGE whose inline property is null is refused, as in Neo4j, but it was refused with an exception that Bolt
 * reports as ArgumentError (a null that arrives at run time) or SyntaxError (a null literal), where Neo4j answers SemanticError
 * for both. {@code CommandSemanticException} is the exception that Bolt reports as SemanticError.
 */
class Issue13844MergeNullSemanticErrorTest extends TestHelper {

  @Test
  void aNullParameterInANodeMergeIsASemanticError() {
    assertThatThrownBy(() -> write("MERGE (n:Issue13844 {p: $v})", Collections.singletonMap("v", null)))
        .isInstanceOf(CommandSemanticException.class);
  }

  @Test
  void aNullVariableInANodeMergeIsASemanticError() {
    assertThatThrownBy(() -> write("WITH null AS x MERGE (n:Issue13844 {p: x}) RETURN n", Map.of()))
        .isInstanceOf(CommandSemanticException.class);
  }

  @Test
  void aNullLiteralInANodeMergeIsASemanticErrorNotASyntaxError() {
    assertThatThrownBy(() -> write("MERGE (n:Issue13844 {p: null})", Map.of()))
        .isInstanceOf(CommandSemanticException.class);
  }

  @Test
  void aNullPropertyOfAMergedRelationshipIsASemanticError() {
    assertThatThrownBy(() -> write("MERGE (a:Issue13844 {p: 1})-[:R {w: $v}]->(b:Issue13844 {p: 2})", Collections.singletonMap("v", null)))
        .isInstanceOf(CommandSemanticException.class);
  }

  @Test
  void aRefusedMergeWritesNothing() {
    assertThatThrownBy(() -> write("MERGE (n:Issue13844 {p: $v})", Collections.singletonMap("v", null))).isInstanceOf(CommandSemanticException.class);

    assertThat(count("MATCH (n:Issue13844) RETURN count(n) AS c")).isZero();
  }

  @Test
  void aMergeWithValuesKeepsWorking() {
    write("MERGE (n:Issue13844 {p: $v})", Map.of("v", 1));
    write("MERGE (n:Issue13844 {p: $v})", Map.of("v", 1));

    assertThat(count("MATCH (n:Issue13844) RETURN count(n) AS c")).isEqualTo(1L);

    // the whole pattern is merged, so its unbound ends are created with the relationship
    write("MERGE (a:Issue13844 {p: 10})-[:R {w: $w}]->(b:Issue13844 {p: 20})", Map.of("w", 5));
    write("MERGE (a:Issue13844 {p: 10})-[:R {w: $w}]->(b:Issue13844 {p: 20})", Map.of("w", 5));

    assertThat(count("MATCH (:Issue13844)-[r:R]->(:Issue13844) RETURN count(r) AS c")).isEqualTo(1L);
  }

  private void write(final String query, final Map<String, Object> params) {
    database.transaction(() -> database.command("opencypher", query, params).close());
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }
}
