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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A BEGIN message whose extra map says {@code tx_type: "IMPLICIT"} opens an unconstrained transaction: the driver sends it for one
 * auto-commit statement (the neo4j JDBC driver sends it for every statement of a connection in auto-commit mode, which is how a
 * {@code CALL { ... } IN TRANSACTIONS} reaches the server). Neo4j accepts that statement in it, and refuses it in a BEGIN without the
 * type.
 */
public class BoltBeginImplicitTypeIT extends BaseBoltServerTest {
  private static final String PROBE_TYPE = "ImplicitProbe";
  private static final String BATCHED    = "MATCH (n:" + PROBE_TYPE + ") CALL { WITH n SET n.done = true } IN TRANSACTIONS OF 2 ROWS";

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

  @Test
  void callInTransactionsRunsInABeginOfTypeImplicit() throws Exception {
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      createProbes(bolt, 5);

      bolt.sendMap(BoltMessage.BEGIN, Map.of("db", getDatabaseName(), "tx_type", "IMPLICIT"));
      assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
      assertThat(runAndPull(bolt, BATCHED).signature()).isEqualTo(BoltMessage.SUCCESS);
      bolt.sendNoFields(BoltMessage.COMMIT);
      assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);

      assertThat(doneProbes()).isEqualTo(5);
    }
  }

  @Test
  void callInTransactionsIsStillRefusedInAnExplicitBegin() throws Exception {
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      createProbes(bolt, 3);

      bolt.begin(getDatabaseName());
      final BoltWireConnection.Summary refused = runAndPull(bolt, BATCHED);
      assertThat(refused.signature()).isEqualTo(BoltMessage.FAILURE);

      bolt.sendNoFields(BoltMessage.RESET);
      assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
      assertThat(doneProbes()).isZero();
    }
  }

  @Test
  void aBeginOfTypeImplicitIsNotImplicitForTheNextTransaction() throws Exception {
    try (final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName())) {
      createProbes(bolt, 3);

      bolt.sendMap(BoltMessage.BEGIN, Map.of("db", getDatabaseName(), "tx_type", "IMPLICIT"));
      assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
      assertThat(runAndPull(bolt, BATCHED).signature()).isEqualTo(BoltMessage.SUCCESS);
      bolt.sendNoFields(BoltMessage.COMMIT);
      assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);

      // the next BEGIN has no type: it is an ordinary transaction and refuses the statement again
      bolt.begin(getDatabaseName());
      assertThat(runAndPull(bolt, BATCHED).signature()).isEqualTo(BoltMessage.FAILURE);
    }
  }

  private void createProbes(final BoltWireConnection bolt, final int count) throws IOException {
    assertThat(runAndPull(bolt, "UNWIND range(1, " + count + ") AS i CREATE (:" + PROBE_TYPE + " {i: i})").signature())
        .isEqualTo(BoltMessage.SUCCESS);
  }

  private int doneProbes() {
    final Database database = getServerDatabase(0, getDatabaseName());
    try (final ResultSet resultSet = database.query("sql", "SELECT count(*) AS c FROM " + PROBE_TYPE + " WHERE done = true")) {
      return ((Number) resultSet.next().getProperty("c")).intValue();
    }
  }

  private static BoltWireConnection.Summary runAndPull(final BoltWireConnection bolt, final String query) throws IOException {
    bolt.run(query);
    final BoltWireConnection.Summary run = bolt.readSummary();
    if (run.signature() != BoltMessage.SUCCESS)
      return run;
    bolt.pull(-1, -1);
    return bolt.readSummary();
  }
}
