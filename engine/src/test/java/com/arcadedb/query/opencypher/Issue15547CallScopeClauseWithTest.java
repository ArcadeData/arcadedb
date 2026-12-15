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
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15547 asked that {@code CALL (a, b) { WITH a CREATE (a)-[:R]->(b) ... }} be refused because the {@code WITH} dropped
 * {@code b}, as the read {@code CALL (a, b) { WITH a RETURN b.k }} was on 26.12.1. Neo4j documents the opposite ("Variables cannot be
 * de-scoped in the inner scope of a subquery": a variable a scope clause imports is global to the body, a {@code WITH} that does not
 * list it leaves it in scope), and both statements run there. The refusal of the read was the defect, fixed by #14315 after 26.12.1;
 * these tests pin that the read and the write agree, and that the write uses the imported {@code b}, never a new node. The
 * old-style importing {@code WITH} is a projection of its own and does de-scope, in Neo4j and here.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue15547CallScopeClauseWithTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE A");
    database.command("sql", "CREATE VERTEX TYPE B");
    database.command("sql", "CREATE EDGE TYPE R");
    database.transaction(() -> database.command("opencypher", "CREATE (:A {k: 1}), (:B {k: 2})").close());
  }

  /** The reporter's control: the imported b is still readable after WITH a. */
  @Test
  void anImportedVariableIsReadableAfterAWithThatDoesNotListIt() {
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (a:A {k: 1}), (b:B {k: 2}) CALL (a, b) { WITH a RETURN b.k AS innerValue } RETURN innerValue")) {
      assertThat(((Number) rs.next().getProperty("innerValue")).intValue()).isEqualTo(2);
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /** The reporter's probe: the CREATE writes between the two imported nodes, and creates no node. */
  @Test
  void aCreateAfterAWithLinksTheImportedNodes() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "MATCH (a:A {k: 1}), (b:B {k: 2}) CALL (a, b) { WITH a CREATE (a)-[:R]->(b) RETURN 1 AS ok } RETURN ok")) {
        assertThat(((Number) rs.next().getProperty("ok")).intValue()).isEqualTo(1);
        assertThat(rs.hasNext()).isFalse();
      }
    });

    assertThat(scannedCount("A")).isEqualTo(1);
    assertThat(scannedCount("B")).isEqualTo(1);
    try (final ResultSet rs = database.query("opencypher", "MATCH (x:A)-[:R]->(y:B) RETURN x.k AS x, y.k AS y")) {
      final Result row = rs.next();
      assertThat(((Number) row.getProperty("x")).intValue()).isEqualTo(1);
      assertThat(((Number) row.getProperty("y")).intValue()).isEqualTo(2);
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /** The old-style importing WITH is a projection: b was never imported, so the write is refused instead of creating a node. */
  @Test
  void anOldStyleImportingWithStillDeScopes() {
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher",
        "MATCH (a:A {k: 1}), (b:B {k: 2}) CALL { WITH a CREATE (a)-[:R]->(b) RETURN 1 AS ok } RETURN ok").close()))
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("Variable 'b' not defined");
    assertThat(scannedCount("R")).isZero();
  }

  /** Counts by scanning the records, not through the cached bucket counter, so a stray record cannot hide behind it. */
  private long scannedCount(final String type) {
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM " + type)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }
}
