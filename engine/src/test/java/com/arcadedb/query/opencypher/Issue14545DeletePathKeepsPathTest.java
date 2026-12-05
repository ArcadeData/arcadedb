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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14545
 * <p>
 * After {@code DELETE p} on a path variable, {@code p} stays a path read through its deletion view, as Neo4j answers and as
 * FOREACH already did: length(p) is 1 and nodes(p) holds 2 entries, while a property of a member still reads as deleted. It used
 * to be the deleted-entity marker, which every path function refused with "got DELETEDENTITYMARKER", rolling the delete back.
 */
class Issue14545DeletePathKeepsPathTest extends TestHelper {
  private static final String PATH = "MATCH p = (:A {v: 1})-[:R]->(:A {v: 2}) ";

  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "CREATE (:A {v: 1})-[:R {w: 3}]->(:A {v: 2})").close());
  }

  @ParameterizedTest
  @ValueSource(strings = { "DELETE p", "DETACH DELETE p" })
  void pathFunctionsStillAnswerAfterThePathIsDeleted(final String delete) {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          PATH + delete + " RETURN length(p) AS l, size(nodes(p)) AS n, size(relationships(p)) AS r")) {
        final Result row = rs.next();
        assertThat(((Number) row.getProperty("l")).longValue()).isEqualTo(1L);
        assertThat(((Number) row.getProperty("n")).longValue()).isEqualTo(2L);
        assertThat(((Number) row.getProperty("r")).longValue()).isEqualTo(1L);
      }
    });
    assertThat(count("MATCH (n:A) RETURN count(n) AS c")).isZero();
  }

  @Test
  void aMemberOfTheDeletedPathStillReadsAsDeleted() {
    assertThatThrownBy(() -> database.transaction(
        () -> database.command("opencypher", PATH + "DELETE p UNWIND nodes(p) AS m RETURN m.v").close()))
        .hasStackTraceContaining("DeletedEntityAccess");
    assertThatThrownBy(() -> database.transaction(
        () -> database.command("opencypher", PATH + "DELETE p UNWIND relationships(p) AS e RETURN e.w").close()))
        .hasStackTraceContaining("DeletedEntityAccess");
    assertThat(count("MATCH (n:A) RETURN count(n) AS c")).isEqualTo(2L);
  }

  @Test
  void aDeletedNodeStillAnswersItsId() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "MATCH (a:A {v: 1})-[r:R]->() DETACH DELETE a RETURN id(a) IS NOT NULL AS i, type(r) AS t")) {
        final Result row = rs.next();
        assertThat((Boolean) row.getProperty("i")).isTrue();
        assertThat((String) row.getProperty("t")).isEqualTo("R");
      }
    });
  }

  private long count(final String cypher) {
    try (final ResultSet rs = database.query("opencypher", cypher)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }
}
