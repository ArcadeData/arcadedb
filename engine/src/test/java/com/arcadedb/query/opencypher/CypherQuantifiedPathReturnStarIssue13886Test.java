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
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13886: {@code RETURN *} after a quantified path pattern that starts the MATCH was refused as "no variables in scope":
 * the variables of such a pattern are its group variables, which the check did not read. A pattern that binds nothing is still refused.
 */
class CypherQuantifiedPathReturnStarIssue13886Test extends TestHelper {

  @BeforeEach
  void load() {
    database.transaction(() -> database.command("opencypher", "CREATE (:QA)-[:QX]->(:QB)").close());
  }

  @Test
  void returnStarAnswersTheGroupVariables() {
    assertThat(columns("MATCH ((a:QA)-[:QX]->(b:QB)){1,3} RETURN *")).containsExactlyInAnyOrder("a", "b");
  }

  @Test
  void aRelationshipGroupVariableIsInScopeToo() {
    assertThat(columns("MATCH ((:QA)-[r:QX]->(:QB)){1,3} RETURN *")).containsExactly("r");
  }

  @Test
  void theGroupVariablesAreLists() {
    try (final ResultSet rs = database.query("opencypher", "MATCH ((a:QA)-[:QX]->(b:QB)){1,3} RETURN *")) {
      assertThat(rs.hasNext()).isTrue();
      final Result row = rs.next();
      assertThat((List<?>) row.getProperty("a")).hasSize(1);
      assertThat((List<?>) row.getProperty("b")).hasSize(1);
    }
  }

  @Test
  void aPatternThatBindsNothingIsStillRefused() {
    assertThatThrownBy(() -> columns("MATCH (:QA) RETURN *")).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("no variables in scope");
    assertThatThrownBy(() -> columns("MATCH ((:QA)-[:QX]->(:QB)){1,3} RETURN *")).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("no variables in scope");
  }

  private Set<String> columns(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      assertThat(rs.hasNext()).isTrue();
      return new HashSet<>(rs.next().getPropertyNames());
    }
  }
}
