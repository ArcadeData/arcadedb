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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.bolt.message.BoltMessage;
import com.arcadedb.database.Database;
import com.arcadedb.server.ArcadeDBServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.Callable;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15765: in production mode a Cypher statement that does not compile (a syntax error, an unknown function or procedure,
 * an undefined variable) was answered with the concealment placeholder, so a missing parenthesis and a misspelled function read
 * the same to the application, and to the language model that corrects a generated query. The text is built from the statement
 * the client sent, never from stored data, so it is the one kind of engine message that is answered in every server mode (the
 * rule of #8749, #9772 and #15496). What fails while the statement RUNS stays concealed, and so does the failure of a statement
 * the engine compiles from a stored value.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue15765BoltProductionCompileErrorsIT extends BaseBoltServerTest {
  private static final String TYPE   = "Doc15765";
  private static final String SECRET = "secret15765";

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("Bolt:com.arcadedb.bolt.BoltProtocolPlugin");
  }

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    super.endTest();
  }

  @BeforeEach
  void createStoredStatement() {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("sql", "CREATE VERTEX TYPE " + TYPE + " IF NOT EXISTS");
    // a statement kept as data, which a procedure compiles while the outer statement runs: a syntax error that names the stored text
    database.transaction(() -> database.newVertex(TYPE).set("statement", "MATCH (" + SECRET + " RETURN 1").save());
  }

  @Test
  void syntaxErrorIsAnsweredInFullInProductionMode() throws Exception {
    final BoltWireConnection.Summary failure = inProduction("MATCH (n RETURN n");

    assertThat(failure.code()).isEqualTo(BoltErrorCodes.SYNTAX_ERROR);
    assertThat(failure.message()).contains("Syntax error at line 1:9").contains("no viable alternative");
  }

  @Test
  void unknownFunctionIsAnsweredInFullInProductionMode() throws Exception {
    final BoltWireConnection.Summary failure = inProduction("RETURN nosuchfn(1)");

    assertThat(failure.code()).isEqualTo(BoltErrorCodes.SYNTAX_ERROR);
    assertThat(failure.message()).contains("Unknown function 'nosuchfn'");
  }

  @Test
  void unknownProcedureIsAnsweredInFullInProductionMode() throws Exception {
    final BoltWireConnection.Summary failure = inProduction("CALL no.such.proc()");

    assertThat(failure.code()).isEqualTo(BoltErrorCodes.PROCEDURE_NOT_FOUND_ERROR);
    assertThat(failure.message()).contains("Unknown procedure/function: no.such.proc");
  }

  @Test
  void undefinedVariableIsAnsweredInFullInProductionMode() throws Exception {
    final BoltWireConnection.Summary failure = inProduction("MATCH (n) RETURN m");

    assertThat(failure.code()).isEqualTo(BoltErrorCodes.SEMANTIC_ERROR);
    assertThat(failure.message()).contains("Variable 'm' not defined");
  }

  /** The reporter's own reproduction: the statement behind EXPLAIN, which compiles and runs nothing. */
  @Test
  void explainedStatementsAreAnsweredInFullInProductionMode() throws Exception {
    assertThat(inProduction("EXPLAIN MATCH (n RETURN n").message()).contains("no viable alternative");
    assertThat(inProduction("EXPLAIN RETURN nosuchfn(1)").message()).contains("Unknown function 'nosuchfn'");
    assertThat(inProduction("EXPLAIN CALL no.such.proc()").message()).contains("Unknown procedure/function: no.such.proc");
    assertThat(inProduction("EXPLAIN MATCH (n) RETURN m").message()).contains("Variable 'm' not defined");
  }

  /** A statement compiled from a stored value is not the client's text: its failure names stored data, and stays concealed. */
  @Test
  void statementCompiledFromStoredDataStaysConcealedInProductionMode() throws Exception {
    final BoltWireConnection.Summary failure = inProduction(
        "MATCH (d:" + TYPE + ") CALL apoc.cypher.run(d.statement, {}) YIELD value RETURN value");

    assertThat(failure.signature()).isEqualTo(BoltMessage.FAILURE);
    assertThat(failure.message()).isEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
  }

  /** A failure raised while the statement runs can quote what it read, and stays concealed. */
  @Test
  void runtimeFailureStaysConcealedInProductionMode() throws Exception {
    final BoltWireConnection.Summary failure = inProduction(
        "MATCH (d:" + TYPE + ") RETURN point({x: 1, y: 2, crs: d.statement, srid: 7203})");

    assertThat(failure.signature()).isEqualTo(BoltMessage.FAILURE);
    assertThat(failure.message()).isEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
  }

  @Test
  void developmentModeKeepsAnsweringInFull() throws Exception {
    final BoltWireConnection.Summary failure = withMode("development", () -> run("MATCH (n) RETURN m"));

    assertThat(failure.code()).isEqualTo(BoltErrorCodes.SEMANTIC_ERROR);
    assertThat(failure.message()).contains("Variable 'm' not defined");
  }

  /** A name nothing answers counts as a possible write, which READ access mode refuses: the refusal names the name, not the write. */
  @Test
  void unknownFunctionInReadAccessModeIsAnsweredInFullInProductionMode() throws Exception {
    final BoltWireConnection.Summary failure = withMode("production", () -> run("RETURN nosuch.fn(1) AS x", Map.of("mode", "r")));

    assertThat(failure.code()).isEqualTo(BoltErrorCodes.SYNTAX_ERROR);
    assertThat(failure.message()).contains("Unknown function 'nosuch.fn'");
  }

  @Test
  void unknownProcedureInReadAccessModeIsAnsweredInFullInProductionMode() throws Exception {
    final BoltWireConnection.Summary failure = withMode("production", () -> run("CALL nosuch.proc() YIELD x RETURN x", Map.of("mode", "r")));

    assertThat(failure.code()).isEqualTo(BoltErrorCodes.PROCEDURE_NOT_FOUND_ERROR);
    assertThat(failure.message()).contains("Unknown procedure/function: nosuch.proc");
  }

  private BoltWireConnection.Summary inProduction(final String query) throws Exception {
    return withMode("production", () -> run(query));
  }

  private BoltWireConnection.Summary run(final String query) throws Exception {
    return run(query, Map.of());
  }

  /** The FAILURE of {@code query}: on RUN, or on the PULL that runs it. */
  private BoltWireConnection.Summary run(final String query, final Map<String, Object> extra) throws Exception {
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      bolt.run(query, extra);
      BoltWireConnection.Summary summary = bolt.readSummary();
      if (summary.signature() == BoltMessage.SUCCESS) {
        bolt.pull(-1, -1);
        summary = bolt.readSummary();
        while (summary.signature() == BoltMessage.RECORD)
          summary = bolt.readSummary();
      }
      assertThat(summary.signature()).isEqualTo(BoltMessage.FAILURE);
      return summary;
    }
  }

  private <T> T withMode(final String mode, final Callable<T> work) throws Exception {
    final Object previous = getServer(0).getConfiguration().getValue(GlobalConfiguration.SERVER_MODE);
    getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_MODE, mode);
    try {
      return work.call();
    } finally {
      getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_MODE, previous);
    }
  }
}
