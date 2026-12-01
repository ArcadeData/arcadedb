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

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14547
 * <p>
 * A node or a relationship deleted inside {@code CALL { WITH a DELETE a }} reads as deleted in the outer query, as after a
 * top-level DELETE: labels(a), keys(a), a.v and SET a.v raise DeletedEntityAccess, while id(a) still answers. labels(a)
 * answered the old labels, and the other reads failed with a raw RecordNotFoundException.
 */
class Issue14547CallDeleteMarksOuterVariableTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "CREATE (:A {v: 1})-[:R {w: 3}]->(:B {v: 2})").close());
  }

  @ParameterizedTest
  @ValueSource(strings = { "RETURN labels(a)", "RETURN keys(a)", "RETURN a.v", "SET a.v = 9", "RETURN properties(a)" })
  void aNodeDeletedInsideCallReadsAsDeleted(final String read) {
    assertThatThrownBy(() -> command("MATCH (a:B) CALL (a) { DETACH DELETE a } " + read)).hasStackTraceContaining(
        "DeletedEntityAccess");
    assertThat(count("MATCH (b:B) RETURN count(b) AS c")).isEqualTo(1L);
  }

  @ParameterizedTest
  @ValueSource(strings = { "RETURN r.w", "RETURN keys(r)", "SET r.w = 9" })
  void aRelationshipDeletedInsideCallReadsAsDeleted(final String read) {
    assertThatThrownBy(() -> command("MATCH ()-[r:R]->() CALL { WITH r DELETE r } " + read)).hasStackTraceContaining(
        "DeletedEntityAccess");
    assertThat(count("MATCH ()-[r:R]->() RETURN count(r) AS c")).isEqualTo(1L);
  }

  @ParameterizedTest
  @ValueSource(strings = { "CALL { WITH a DETACH DELETE a }", "CALL (a) { DETACH DELETE a }" })
  void aDeletedNodeStillAnswersItsIdAndTheDeleteCommits(final String call) {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", "MATCH (a:B) " + call + " RETURN id(a) IS NOT NULL AS i")) {
        assertThat((Boolean) rs.next().getProperty("i")).isTrue();
      }
    });
    assertThat(count("MATCH (b:B) RETURN count(b) AS c")).isZero();
  }

  @ParameterizedTest
  @ValueSource(strings = { "CALL (a) { SET a.v = 7 }|7", "CALL (a) { MATCH (x:A) DETACH DELETE x }|2" })
  void aNodeTheBodyKeepsIsReadAsTheBodyLeftIt(final String callAndValue) {
    final String[] parts = callAndValue.split("\\|");
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", "MATCH (a:B) " + parts[0] + " RETURN a.v AS v")) {
        assertThat(((Number) rs.next().getProperty("v")).longValue()).isEqualTo(Long.parseLong(parts[1]));
      }
    });
  }

  private void command(final String cypher) {
    database.transaction(() -> database.command("opencypher", cypher).close());
  }

  private long count(final String cypher) {
    try (final ResultSet rs = database.query("opencypher", cypher)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }
}
