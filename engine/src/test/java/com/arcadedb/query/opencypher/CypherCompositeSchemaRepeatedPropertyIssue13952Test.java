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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13952: a property listed twice in the composite of a {@code CREATE INDEX}, {@code CREATE CONSTRAINT} or
 * {@code CREATE FULLTEXT INDEX} is refused before anything is created, with Neo4j's text. Read from a live Neo4j 5.26.33. So is a
 * label or relationship type listed twice in {@code FOR (n:A|A)}, and {@code IF NOT EXISTS} does not hide either refusal.
 */
class CypherCompositeSchemaRepeatedPropertyIssue13952Test extends TestHelper {
  @Test
  void aRepeatedPropertyIsRefusedAndNothingIsCreated() {
    database.command("opencypher", "CREATE (:RPX {q: 1, r: 2})-[:RPT {q: 1}]->(:RPX)");
    final String[][] cases = {
        { "CREATE INDEX rpx_i1 FOR (n:RPX) ON (n.q, n.q)", "Index on (:RPX {q, q}) includes a property more than once." },
        { "CREATE INDEX rpx_i2 FOR (n:RPX) ON (n.q, n.r, n.q)", "Index on (:RPX {q, r, q}) includes a property more than once." },
        { "CREATE INDEX rpx_i3 FOR ()-[r:RPT]-() ON (r.q, r.q)", "Index on ()-[:RPT {q, q}]-() includes a property more than once." },
        { "CREATE CONSTRAINT rpx_c1 FOR (n:RPX) REQUIRE (n.q, n.q) IS UNIQUE", "Constraint on (:RPX {q, q}) includes a property more than once." },
        { "CREATE CONSTRAINT rpx_c2 FOR ()-[r:RPT]-() REQUIRE (r.q, r.q) IS UNIQUE", "Constraint on ()-[:RPT {q, q}]-() includes a property more than once." },
        { "CREATE FULLTEXT INDEX rpx_i4 FOR (n:RPX) ON EACH [n.q, n.q]", "Index on (:RPX {q, q}) includes a property more than once." },
        { "CREATE FULLTEXT INDEX rpx_i5 FOR ()-[r:RPT]-() ON EACH [r.q, r.q]", "Index on ()-[:RPT {q, q}]-() includes a property more than once." },
        { "CREATE INDEX rpx_i6 IF NOT EXISTS FOR (n:RPX) ON (n.q, n.q)", "Index on (:RPX {q, q}) includes a property more than once." },
        { "CREATE CONSTRAINT rpx_c3 FOR (n:RPX) REQUIRE (n.q, n.q) IS NODE KEY", "Constraint on (:RPX {q, q}) includes a property more than once." },
        { "CREATE CONSTRAINT rpx_c4 IF NOT EXISTS FOR (n:RPX) REQUIRE (n.q, n.q) IS UNIQUE", "Constraint on (:RPX {q, q}) includes a property more than once." },
        { "CREATE FULLTEXT INDEX rpx_i7 FOR (n:RPX|RPX) ON EACH [n.q]", "Index on (:RPX:RPX {q}) includes a label more than once." },
        { "CREATE FULLTEXT INDEX rpx_i8 FOR ()-[r:RPT|RPT]-() ON EACH [r.q]", "Index on ()-[:RPT|RPT {q}]-() includes a relationship type more than once." } };
    for (final String[] c : cases)
      assertThatThrownBy(() -> database.command("opencypher", c[0]).close()).as(c[0]).isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining(c[1]);
    try (final ResultSet rs = database.query("opencypher",
        "SHOW INDEXES YIELD name WHERE name STARTS WITH 'rpx_' RETURN count(*) AS c")) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
    }
    try (final ResultSet rs = database.query("opencypher", "SHOW CONSTRAINTS YIELD name WHERE name STARTS WITH 'rpx_' RETURN count(*) AS c")) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
    }
  }

  @Test
  void distinctCompositesAndSinglePropertiesStillCreate() {
    database.command("opencypher", "CREATE INDEX rpx_ok1 FOR (n:RPX) ON (n.q, n.r)").close();
    database.command("opencypher", "CREATE INDEX rpx_ok2 FOR (n:RPX) ON (n.q)").close();
    database.command("opencypher", "CREATE CONSTRAINT rpx_ok3 FOR (n:RPX) REQUIRE (n.r, n.q) IS UNIQUE").close();
    database.command("opencypher", "CREATE FULLTEXT INDEX rpx_ok4 FOR (n:RPX|RPY) ON EACH [n.q, n.r]").close();
    try (final ResultSet rs = database.query("opencypher", "SHOW INDEXES YIELD name WHERE name STARTS WITH 'rpx_ok' RETURN collect(name) AS c")) {
      assertThat(rs.next().<List<String>>getProperty("c")).containsExactlyInAnyOrder("rpx_ok1", "rpx_ok2", "rpx_ok3", "rpx_ok4");
    }
    try (final ResultSet rs = database.query("opencypher", "SHOW CONSTRAINTS YIELD name WHERE name = 'rpx_ok3' RETURN count(*) AS c")) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(1L);
    }
  }
}
