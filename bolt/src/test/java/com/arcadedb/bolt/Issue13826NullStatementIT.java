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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13826: a RUN without a statement was run as a query with a null statement, so the server answered
 * {@code Neo.DatabaseError.General.UnknownError} with the text of a Java NullPointerException and left the connection dead: the
 * next request of the client was never answered. A statement that is not a string failed the same way, with a ClassCastException.
 * Neo4j refuses both with {@code Neo.ClientError.Request.Invalid} ("Illegal value for field "statement": Unexpected type: Expected
 * STRING but got NONE") and answers the next request as usual.
 */
class Issue13826NullStatementIT extends BaseBoltServerTest {
  private static final int READ_TIMEOUT_MS = 10_000;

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
  void aRunWithoutAStatementIsRefusedAndTheConnectionGoesOn() throws Exception {
    try (final BoltWireConnection bolt = connect()) {
      // Twice: the refusal leaves nothing behind that changes how the next one is answered
      for (int i = 0; i < 2; i++) {
        bolt.runWithStatementField(null);
        assertRefused(bolt.readSummary(), "NONE");
      }

      assertReturnsOne(bolt);
    }
  }

  @Test
  void aRunWhoseStatementIsNotAStringIsRefusedAndTheConnectionGoesOn() throws Exception {
    try (final BoltWireConnection bolt = connect()) {
      bolt.runWithStatementField(42L);
      assertRefused(bolt.readSummary(), "INTEGER");

      bolt.runWithStatementField(Map.of("query", "RETURN 1"));
      assertRefused(bolt.readSummary(), "MAP");

      assertReturnsOne(bolt);
    }
  }

  @Test
  void aRunWithoutAStatementInsideATransactionLeavesTheTransactionUsable() throws Exception {
    try (final BoltWireConnection bolt = connect()) {
      bolt.begin(getDatabaseName());

      bolt.runWithStatementField(null);
      assertRefused(bolt.readSummary(), "NONE");

      assertReturnsOne(bolt);
      bolt.sendNoFields(BoltMessage.COMMIT);
      assertThat(bolt.readSummary().signature()).as("the transaction must still commit").isEqualTo(BoltMessage.SUCCESS);
    }
  }

  private BoltWireConnection connect() throws IOException {
    final BoltWireConnection bolt = new BoltWireConnection(getServerBoltPort(), getDatabaseName());
    bolt.setReadTimeout(READ_TIMEOUT_MS);
    return bolt;
  }

  private static void assertRefused(final BoltWireConnection.Summary summary, final String sentType) {
    assertThat(summary.signature()).as("a RUN whose statement is %s must be refused", sentType).isEqualTo(BoltMessage.FAILURE);
    assertThat(summary.code()).isEqualTo("Neo.ClientError.Request.Invalid");
    assertThat(summary.message()).isEqualTo(
        "Illegal value for field \"statement\": Unexpected type: Expected STRING but got " + sentType);
  }

  private void assertReturnsOne(final BoltWireConnection bolt) throws IOException {
    bolt.run("RETURN 1 AS x", Map.of("db", getDatabaseName()));
    assertThat(bolt.readSummary().signature()).as("the connection must answer the next RUN").isEqualTo(BoltMessage.SUCCESS);
    bolt.pull(-1, -1);
    final BoltWireConnection.Summary pulled = bolt.readSummary();
    assertThat(pulled.signature()).isEqualTo(BoltMessage.SUCCESS);
    assertThat(pulled.records()).hasSize(1);
  }
}
