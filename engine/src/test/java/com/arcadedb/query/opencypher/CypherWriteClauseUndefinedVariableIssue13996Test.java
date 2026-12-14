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

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/13996: an undefined variable in the inline property values of a
 * MERGE pattern, in a {@code $(expr)} label of a CREATE or MERGE pattern, or in {@code SET n:$(expr)} is refused before the
 * statement runs, as it already was in a CREATE property value, in {@code SET n.p = expr} and in {@code REMOVE n:$(expr)}. When
 * the expression did not read the name at run time ({@code coalesce(1, missing)}) the statement used to run and write.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherWriteClauseUndefinedVariableIssue13996Test extends TestHelper {

  private List<Result> rows(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.stream().toList();
    }
  }

  private void write(final String command) {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", command)) {
        rs.stream().toList();
      }
    });
  }

  @Test
  void anUndefinedVariableInAWriteClauseIsRefusedBeforeItRuns() {
    for (final String command : List.of(
        "MERGE (n:WSV1 {p: coalesce(1, missing)})",
        "MERGE (a:WSV1)-[:WSVR {w: coalesce(1, missing)}]->(b:WSV1)",
        "CREATE (n:$(coalesce('WSV1', missing)))",
        "MERGE (n:$(coalesce('WSV1', missing)))",
        "CREATE (n) SET n:$(coalesce('WSV1', missing))",
        "MERGE (n:WSV2) ON CREATE SET n:$(coalesce('WSV1', missing))",
        "UNWIND [1] AS i FOREACH (x IN [1] | MERGE (n:WSV1 {p: coalesce(1, missing)}))"))
      assertThatThrownBy(() -> write(command)).as(command).isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable: Variable 'missing' not defined");

    // nothing was written
    assertThat(database.getSchema().existsType("WSV1")).isFalse();
    assertThat(database.getSchema().existsType("WSV2")).isFalse();
  }

  /** The names in scope keep working, the variables the MERGE pattern itself binds included. */
  @Test
  void theNamesInScopeAreAccepted() {
    write("UNWIND ['WSV1'] AS t MERGE (n:$(t) {p: 1})");
    write("UNWIND ['WSV1'] AS t CREATE (n:$(t) {p: 2}) SET n:$(t + 'X')");
    write("UNWIND [3] AS v MERGE (a:WSV1 {p: v})-[:WSVR {w: v}]->(b:WSV1 {p: a.p + 1})");
    write("UNWIND ['WSV1'] AS t FOREACH (x IN [5] | MERGE (n:$(t) {p: x}))");

    assertThat(rows("MATCH (n:WSV1) RETURN n.p AS p ORDER BY p")).extracting(r -> ((Number) r.getProperty("p")).intValue())
        .containsExactly(1, 2, 3, 4, 5);
    assertThat(rows("MATCH (n:WSV1X) RETURN n")).hasSize(1);
    assertThat(rows("MATCH ()-[r:WSVR]->() RETURN r.w AS w")).hasSize(1);
  }
}
