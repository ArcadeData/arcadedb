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
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14355: {@code EXPLAIN} and {@code PROFILE} were only recognised with a plain space after the keyword, so the way the
 * Neo4j manual writes them ({@code PROFILE} on a line of its own) was a syntax error. Neo4j 5.26.34 and 2025.10.1 accept any
 * whitespace.
 */
class CypherPlanKeywordWhitespaceIssue14355Test extends TestHelper {
  private static final String[] SEPARATORS = { " ", "  ", "\n", "\t", "\r\n", " \n  ", "\n\n" };

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("Person");
    database.transaction(() -> database.command("opencypher", "CREATE (:Person {name: 'a'})").close());
  }

  @Test
  void profileRunsTheStatementWhateverWhitespaceFollowsTheKeyword() {
    for (final String separator : SEPARATORS) {
      for (final String prefix : new String[] { "", "// c\n", "CYPHER 5\n" }) {
        final String statement = prefix + "PROFILE" + separator + "MATCH (p:Person) RETURN p.name AS name";
        try (final ResultSet rs = database.command("opencypher", statement)) {
          assertThat((String) rs.next().getProperty("name")).as(statement).isEqualTo("a");
          assertThat(rs.getExecutionPlan()).as(statement).isPresent();
        }
        try (final ResultSet rs = database.query("opencypher", statement)) {
          assertThat((String) rs.next().getProperty("name")).as(statement).isEqualTo("a");
        }
      }
    }
  }

  @Test
  void explainPlansTheStatementWhateverWhitespaceFollowsTheKeyword() {
    for (final String separator : SEPARATORS) {
      final String statement = "EXPLAIN" + separator + "MATCH (p:Person) RETURN p.name AS name";
      try (final ResultSet rs = database.query("opencypher", statement)) {
        assertThat((Object) rs.next().getProperty("executionPlan")).as(statement).isNotNull();
      }
      try (final ResultSet rs = database.command("opencypher", statement)) {
        assertThat((Object) rs.next().getProperty("executionPlan")).as(statement).isNotNull();
      }
    }
  }

  @Test
  void anExplainDoesNotRunAWriteAndAProfileDoes() {
    database.transaction(() -> database.command("opencypher", "EXPLAIN\nCREATE (:Person {name: 'explained'})").close());
    assertThat(count("explained")).isZero();
    database.transaction(() -> database.command("opencypher", "PROFILE\nCREATE (:Person {name: 'profiled'})").close());
    assertThat(count("profiled")).isEqualTo(1);
  }

  @Test
  void analyzeReadsTheKeywordAsTheStatementItWraps() {
    final QueryEngine cypher = database.getQueryEngine("opencypher");
    for (final String separator : SEPARATORS) {
      // an EXPLAIN only plans, so it stays idempotent; a PROFILE executes what it wraps, so a write is no read
      assertThat(cypher.analyze("EXPLAIN" + separator + "CREATE (:Person)").isIdempotent()).as("EXPLAIN" + separator).isTrue();
      assertThat(cypher.analyze("PROFILE" + separator + "CREATE (:Person)").isIdempotent()).as("PROFILE" + separator).isFalse();
      assertThat(cypher.analyze("PROFILE" + separator + "MATCH (p:Person) RETURN p").isIdempotent()).as("PROFILE read" + separator).isTrue();
    }
  }

  @Test
  void aNameThatStartsLikeAKeywordIsNotOne() {
    // no whitespace after the keyword: a variable or a function, not the prefix
    try (final ResultSet rs = database.query("opencypher", "WITH 1 AS PROFILEx RETURN PROFILEx AS v")) {
      assertThat((Object) rs.next().getProperty("v")).isEqualTo(1L);
    }
  }

  private long count(final String name) {
    try (final ResultSet rs = database.query("opencypher", "MATCH (p:Person {name: '" + name + "'}) RETURN count(p) AS c")) {
      return rs.next().<Long>getProperty("c");
    }
  }
}
