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
package com.arcadedb.bolt;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A Cypher function handed a stored value of a type it does not accept ({@code size(n.i)}, {@code abs(n.s)}, ...) is, once Bolt
 * classifies it, Neo4j's {@code Neo.ClientError.Statement.TypeError}, not {@code SemanticError} (issue #13859). The exception is the
 * one the engine raises, not a hand-built one: what the classifier sees is what a Bolt session would pass it.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class FunctionArgumentBoltTypeErrorTest {
  private Database database;

  @BeforeEach
  void setup() {
    final DatabaseFactory factory = new DatabaseFactory("./target/databases/test-function-argument-bolt-type-error");
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    database.getSchema().createVertexType("T");
    database.transaction(() -> database.command("opencypher", "CREATE (:T {i: 42, s: 'ab', l: [1, 2]})"));
  }

  @AfterEach
  void teardown() {
    if (database != null) {
      if (database.isTransactionActive())
        database.rollback();
      database.drop();
    }
  }

  private Throwable failureOf(final String query) {
    try (final ResultSet result = database.query("opencypher", query)) {
      while (result.hasNext())
        result.next();
    } catch (final RuntimeException e) {
      return e;
    }
    throw new AssertionError("expected " + query + " to fail");
  }

  @Test
  void aStoredValueOfTheWrongTypeIsNeo4jsTypeError() {
    for (final String expression : List.of("size(n.i)", "abs(n.s)", "toLower(n.i)", "head(n.i)", "reverse(n.i)", "range(1, n.s)",
        "sqrt(n.l)"))
      assertThat(BoltNetworkExecutor.classifyExecutionError(failureOf("MATCH (n:T) RETURN " + expression + " AS x"),
          BoltErrorCodes.DATABASE_ERROR)).as(expression).isEqualTo(BoltErrorCodes.TYPE_ERROR);
  }
}
