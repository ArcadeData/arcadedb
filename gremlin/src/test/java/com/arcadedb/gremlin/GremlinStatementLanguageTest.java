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
package com.arcadedb.gremlin;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.QueryNotIdempotentException;
import com.arcadedb.query.OperationType;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;
import java.util.NoSuchElementException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A Gremlin statement is analysed in the language it runs in. The engine and the text decide that language: the {@code groovy}
 * engine runs every statement as Groovy, the {@code auto} engine only the statements the Gremlin grammar cannot read, and the
 * {@code java} engine none.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GremlinStatementLanguageTest {
  private ArcadeGraph graph;
  private Database    database;

  @BeforeEach
  void setup() {
    graph = ArcadeGraph.open("./target/test-gremlin-statement-language");
    database = (Database) graph.getDatabase();
    database.getSchema().createVertexType("Item");
    database.transaction(() -> database.newVertex("Item").set("name", "first").save());
  }

  @AfterEach
  void teardown() {
    if (graph != null) {
      bindUser(null);
      graph.drop();
    }
  }

  @Test
  void theGroovyEngineAnalysesAStatementTheGrammarReadsAsGroovy() {
    useEngine("groovy");

    final QueryEngine.AnalyzedQuery analyzed = database.getQueryEngine("gremlin").analyze("g.V().count()");

    assertThat(analyzed.isIdempotent()).isFalse();
    assertThat(analyzed.writesNothing()).isFalse();
    assertThat(analyzed.getOperationTypes()).containsExactlyInAnyOrder(OperationType.values());
    assertThatThrownBy(() -> database.query("gremlin", "g.V().count()").close()).isInstanceOf(QueryNotIdempotentException.class);

    try (final ResultSet rs = database.command("gremlin", "g.V().count()")) {
      assertThat(rs.next().<Long>getProperty("result")).isEqualTo(1L);
    }
  }

  @Test
  void theGroovyEngineAnalysisIsRefusedToAUserWhoMayNotRunGroovy() {
    useEngine("groovy");
    bindUser(userOfTheDatabase());

    assertThatThrownBy(() -> database.getQueryEngine("gremlin").analyze("g.V().count()"))
        .hasStackTraceContaining("reserved to the server administrator");
  }

  @ParameterizedTest
  @ValueSource(strings = {
      // NOTHING TO ANSWER
      "g.V().has('name', 'missing').next()",
      // A VALUE OF THE WRONG CLASS MET BY A RUNNING STEP, WHICH THE GRAMMAR PARSER REPORTS AS ITS OWN EXCEPTION
      "g.inject('a').sum().next()" })
  void theAutoEngineRunsOnceAStatementTheGrammarReads(final String failingTail) {
    useEngine("auto");
    final String statement = "g.addV('Item').property('name', 'second').iterate(); " + failingTail;

    database.begin();
    try {
      assertThatThrownBy(() -> graph.gremlin(statement).execute()).isInstanceOfAny(CommandExecutionException.class,
          CommandParsingException.class);
      assertThat(database.countType("Item", true)).as("the first part of '%s' is applied once", statement).isEqualTo(2L);
    } finally {
      database.rollback();
    }
  }

  @Test
  void theAutoEngineAnswersAFailedRunWithItsOwnError() {
    useEngine("auto");
    bindUser(userOfTheDatabase());

    assertThatThrownBy(() -> graph.gremlin("g.V().has('name', 'missing').next()").execute()).isInstanceOf(
        CommandExecutionException.class).hasRootCauseInstanceOf(NoSuchElementException.class);
  }

  @Test
  void theAutoEngineReportsAParameterOfTheWrongClassAsAParsingError() {
    useEngine("auto");
    final String statement = "g.V().limit(x)";
    final Map<String, Object> parameters = Map.of("x", "one");

    final ArcadeGremlin gremlin = graph.gremlin(statement);
    gremlin.setParameters(parameters);
    assertThatThrownBy(gremlin::parse).isInstanceOf(CommandParsingException.class);
    assertThatThrownBy(() -> database.query("gremlin", statement, parameters).close()).isInstanceOf(CommandParsingException.class);
    assertThatThrownBy(() -> database.command("gremlin", statement, parameters).close()).isInstanceOf(
        CommandParsingException.class);
  }

  @Test
  void theAutoEngineStillRunsAsGroovyAStatementTheGrammarCannotRead() {
    useEngine("auto");
    final String statement = "def names = g.V().values('name').toList(); names.size()";

    assertThat(database.getQueryEngine("gremlin").analyze(statement).getOperationTypes()).containsExactlyInAnyOrder(
        OperationType.values());
    try (final ResultSet rs = database.command("gremlin", statement)) {
      assertThat(rs.next().<Number>getProperty("result").intValue()).isEqualTo(1);
    }
  }

  private void useEngine(final String engine) {
    database.getConfiguration().setValue(GlobalConfiguration.GREMLIN_ENGINE, engine);
  }

  private void bindUser(final SecurityDatabaseUser user) {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(user);
  }

  /** May do everything on the database, but is not the administrator of the server. */
  private static SecurityDatabaseUser userOfTheDatabase() {
    return new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "member";
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return true;
      }

      @Override
      public long getResultSetLimit() {
        return -1L;
      }

      @Override
      public long getReadTimeout() {
        return -1L;
      }
    };
  }
}
