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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.opencypher.procedures.CypherProcedureRegistry;
import com.arcadedb.query.opencypher.procedures.dbms.DbmsInfo;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code dbms.components()}, {@code dbms.info()}, {@code db.ping()} and {@code dbms.clientConfig()} are registry procedures, so they answer wherever a
 * {@code CALL} is allowed (after {@code UNWIND} / {@code WITH}, in a subquery, in a {@code UNION} branch, over every wire), as in Neo4j, and not only as
 * the Bolt executor's interception of a standalone {@code CALL}.
 */
class CypherSystemProceduresTest extends TestHelper {

  // Regression: #13719
  @Test
  void theProceduresAreRegistered() {
    for (final String name : List.of("dbms.components", "dbms.info", "db.ping", "dbms.clientConfig"))
      assertThat(CypherProcedureRegistry.hasProcedure(name)).as(name).isTrue();
  }

  // Regression: #13719
  @Test
  void standaloneCallsAnswerNeo4jsColumns() {
    assertThat(CypherProcedureRegistry.get("dbms.components").getYieldFields()).containsExactly("name", "versions", "edition");
    assertThat(CypherProcedureRegistry.get("dbms.info").getYieldFields()).containsExactly("id", "name", "creationDate");
    assertThat(CypherProcedureRegistry.get("db.ping").getYieldFields()).containsExactly("success");
    assertThat(CypherProcedureRegistry.get("dbms.clientConfig").getYieldFields()).containsExactly("name", "description", "value",
        "dynamic", "defaultValue", "startupValue", "explicitlySet", "validValues");

    final List<Result> components = rows("CALL dbms.components()");
    assertThat(components).hasSize(1);
    assertThat(components.getFirst().<String>getProperty("name")).isEqualTo("Neo4j Kernel");
    assertThat(components.getFirst().<List<String>>getProperty("versions")).containsExactly("5.26.0");
    assertThat(components.getFirst().<String>getProperty("edition")).isEqualTo("community");
    assertThat(rows("CALL db.ping()").getFirst().<Boolean>getProperty("success")).isTrue();
    assertThat(rows("CALL dbms.info() YIELD id, name RETURN id, name").getFirst().<String>getProperty("id"))
        .startsWith("arcadedb-");
    assertThat(rows("CALL dbms.clientConfig()")).isEmpty();
  }

  // Regression: #13719
  /** The statement of the report. */
  @Test
  void chainedAfterUnwindAndWith() {
    assertThat(rows("UNWIND [1] AS x CALL dbms.components() YIELD name RETURN name").stream()
        .map(r -> r.<String>getProperty("name"))).containsExactly("Neo4j Kernel");
    assertThat(rows("WITH 1 AS x CALL dbms.components() YIELD edition RETURN x, edition").getFirst().<String>getProperty("edition"))
        .isEqualTo("community");
    assertThat(rows("UNWIND [1, 2, 3] AS x CALL db.ping() YIELD success RETURN x, success")).hasSize(3);
    assertThat(rows("WITH 1 AS x CALL dbms.info() YIELD name RETURN x, name")).hasSize(1);
    assertThat(rows("UNWIND [1, 2] AS x CALL dbms.clientConfig() YIELD name RETURN x, name")).isEmpty();
  }

  // Regression: #13719
  @Test
  void inASubqueryAndAUnionBranch() {
    assertThat(rows("CALL () { CALL dbms.components() YIELD edition RETURN edition } RETURN edition").getFirst()
        .<String>getProperty("edition")).isEqualTo("community");
    assertThat(rows("CALL { CALL db.ping() YIELD success RETURN success AS v } RETURN v").getFirst().<Boolean>getProperty("v"))
        .isTrue();
    final List<Result> union = rows("RETURN 1 AS v UNION CALL dbms.components() YIELD name AS v RETURN v");
    assertThat(union).hasSize(2);
    assertThat(union.stream().map(r -> r.getProperty("v"))).containsExactlyInAnyOrder(1L, "Neo4j Kernel");
  }

  // Regression: #13719
  /** What Spring Data Neo4j and neo4j-migrations send to learn the server version. */
  @Test
  void theVersionProbeOfTheMappers() {
    final List<Result> rows = rows(
        "CALL dbms.components() YIELD versions, edition UNWIND versions AS version RETURN version, edition");
    assertThat(rows).hasSize(1);
    assertThat(rows.getFirst().<String>getProperty("version")).isEqualTo("5.26.0");
  }

  // Regression: #13719
  @Test
  void anArgumentIsAnArityError() {
    for (final String call : List.of("dbms.components(1)", "dbms.info(1)", "db.ping(1)", "dbms.clientConfig(1)"))
      assertThatThrownBy(() -> rows("UNWIND [1] AS x CALL " + call + " YIELD * RETURN x")).as(call)
          .isInstanceOf(RuntimeException.class);
  }

  // Regression: #13719
  /**
   * dbms.info names the server that opened the database, by the name that server bound to it: the server name is a server-scoped
   * setting the database configuration does not carry. A database no server opened answers the configured value.
   */
  @Test
  void dbmsInfoAnswersTheNameTheServerBound() {
    final String configured = database.getConfiguration().getValueAsString(GlobalConfiguration.SERVER_NAME);
    final Result embedded = rows("CALL dbms.info()").getFirst();
    assertThat(embedded.<String>getProperty("name")).isEqualTo(configured);
    assertThat(embedded.<String>getProperty("id")).isEqualTo("arcadedb-" + configured);

    final DatabaseInternal internal = (DatabaseInternal) database;
    internal.setWrapper(DbmsInfo.SERVER_NAME_WRAPPER, "bound-node");
    try {
      for (final String statement : List.of("CALL dbms.info()", "UNWIND [1] AS x CALL dbms.info() YIELD id, name RETURN id, name")) {
        final Result bound = rows(statement).getFirst();
        assertThat(bound.<String>getProperty("name")).as(statement).isEqualTo("bound-node");
        assertThat(bound.<String>getProperty("id")).as(statement).isEqualTo("arcadedb-bound-node");
      }
    } finally {
      internal.setWrapper(DbmsInfo.SERVER_NAME_WRAPPER, null);
    }
  }

  private List<Result> rows(final String statement) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet resultSet = database.query("opencypher", statement)) {
      while (resultSet.hasNext())
        rows.add(resultSet.next());
    }
    return rows;
  }
}
