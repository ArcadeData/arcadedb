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
package com.arcadedb.query.sql;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issues #15032 and #15033: a statement the engine refuses for what it says, not for what the database holds, is refused with a
 * {@link CommandSemanticException} (HTTP 400, gRPC INVALID_ARGUMENT), as the SELECT FROM index: refusals already are (#11850).
 * They were thrown as a plain CommandExecutionException or a raw UnsupportedOperationException, both answered as a server fault.
 */
class SQLStatementRefusalIssue15032Test extends TestHelper {

  @BeforeEach
  void createGraph() {
    for (final String statement : List.of("CREATE VERTEX TYPE V", "CREATE PROPERTY V.i INTEGER", "CREATE PROPERTY V.s STRING",
        "CREATE INDEX ON V (i) UNIQUE", "CREATE INDEX ON V (s) UNIQUE_HASH", "CREATE EDGE TYPE E"))
      database.command("sql", statement);
    database.transaction(() -> {
      database.command("sql", "INSERT INTO V SET i = 1, s = 'a', l = [1, 2]");
      database.command("sql", "INSERT INTO V SET i = 2, s = 'b'");
      database.command("sql", "CREATE EDGE E FROM (SELECT FROM V WHERE i = 1) TO (SELECT FROM V WHERE i = 2)");
    });
  }

  @Test
  void aRefusalForTheStatementIsASemanticError() {
    for (final String statement : List.of(//
        "DELETE VERTEX FROM E",//
        "DELETE VERTEX FROM index:`V[i]` WHERE key = 1",//
        "DELETE FROM index:`V[s]`",//
        "DELETE FROM index:`V[i]` LIMIT 1",//
        "DELETE FROM index:`V[i]` WHERE key = 1 LIMIT 1",//
        "DELETE FROM index:`V[i]` WHERE key > 1 OR key < 0",//
        "DELETE FROM index:`V[i]` WHERE key LIKE 'x'",//
        "SELECT FROM index:`V[i]` WHERE key MATCHES 'x'",//
        "SELECT FROM index:`V[i]` WHERE key <> 1",//
        "TRAVERSE out() FROM index:`V[s]`",//
        "TRAVERSE out() FROM first([1])",//
        "SELECT expand(out()) + 1 FROM V",//
        "UPDATE V REMOVE i + 1",//
        "UPDATE V REMOVE i.asString()",//
        "DELETE FROM (SELECT 5)",//
        "CREATE GRAPH ANALYTICAL VIEW gav VERTEX TYPES (V) EDGE TYPES (E) UPDATE MODE nope",//
        // #15033: these threw a raw UnsupportedOperationException
        "UPDATE V SET l[@this = 1] = 5",//
        "UPDATE V REMOVE l[@this = 1]",//
        "UPDATE V REMOVE l[null]",//
        "SELECT FROM V WHERE i NEAR 1",//
        "SELECT FROM V WHERE i WITHIN [[1, 2]]"))
      assertThatThrownBy(() -> database.transaction(() -> {
        // drained: several of these refusals are thrown only once a row is pulled
        try (final ResultSet rs = database.command("sql", statement)) {
          while (rs.hasNext())
            rs.next();
        }
      })).as(statement)
          .isInstanceOf(CommandSemanticException.class);

    // nothing was changed by any of them
    assertThat(database.countType("V", false)).isEqualTo(2);
    assertThat(database.countType("E", false)).isEqualTo(1);
    try (final ResultSet rs = database.query("sql", "SELECT l FROM V WHERE i = 1")) {
      assertThat(rs.next().<List<Integer>>getProperty("l")).containsExactly(1, 2);
    }
  }
}
