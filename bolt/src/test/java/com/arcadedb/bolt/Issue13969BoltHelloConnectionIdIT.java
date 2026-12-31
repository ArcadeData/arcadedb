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
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13969: the {@code connection_id} a HELLO is answered with is the name {@code SHOW TRANSACTIONS} gives the same
 * connection. It used to be built from the id of the thread serving the connection, a sequence unrelated to the
 * connection counter the listings use, so the id a driver logs found nothing, or another connection, in the listing.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class Issue13969BoltHelloConnectionIdIT extends BaseBoltServerTest {
  private static final String SHOW_OWN_CONNECTION = "SHOW TRANSACTIONS YIELD connectionId, currentQuery";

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
  void theDeferredAuthHelloNamesTheConnectionAsShowTransactionsDoes() throws Exception {
    try (final BoltWireConnection bolt = BoltWireConnection.beforeHello(getServerBoltPort())) {
      // Bolt 5.1+: a HELLO without credentials is answered before the LOGON authenticates the connection
      final String helloConnectionId = hello(bolt, Map.of("user_agent", "issue-13969/1.0"));
      bolt.logon();

      assertThat(listedConnectionId(bolt)).isEqualTo(helloConnectionId);
    }
  }

  @Test
  void theAuthenticatedHelloNamesTheConnectionAsShowTransactionsDoes() throws Exception {
    try (final BoltWireConnection bolt = BoltWireConnection.beforeHello(getServerBoltPort())) {
      // Credentials in the HELLO itself: the connection is authenticated by it, with no LOGON
      final String helloConnectionId = hello(bolt,
          Map.of("user_agent", "issue-13969/1.0", "scheme", "basic", "principal", "root", "credentials",
              DEFAULT_PASSWORD_FOR_TESTS));

      assertThat(listedConnectionId(bolt)).isEqualTo(helloConnectionId);
    }
  }

  @Test
  void twoConnectionsAreNamedApartAndEachFindsItself() throws Exception {
    try (final BoltWireConnection first = BoltWireConnection.beforeHello(getServerBoltPort());
        final BoltWireConnection second = BoltWireConnection.beforeHello(getServerBoltPort())) {
      final String firstId = hello(first, Map.of("user_agent", "issue-13969/1.0"));
      final String secondId = hello(second, Map.of("user_agent", "issue-13969/1.0"));
      first.logon();
      second.logon();

      assertThat(firstId).isNotEqualTo(secondId);
      // Asked in the opposite order of the HELLOs, so neither answer can be the other's by position
      assertThat(listedConnectionId(second)).isEqualTo(secondId);
      assertThat(listedConnectionId(first)).isEqualTo(firstId);
    }
  }

  /** Sends a HELLO and returns the {@code connection_id} of its answer. */
  private static String hello(final BoltWireConnection bolt, final Map<String, Object> extra) throws IOException {
    bolt.sendMap(BoltMessage.HELLO, extra);
    final BoltWireConnection.Summary answer = bolt.readSummary();
    assertThat(answer.signature()).isEqualTo(BoltMessage.SUCCESS);
    assertThat(answer.metadata().get("connection_id")).isInstanceOf(String.class);
    final String connectionId = (String) answer.metadata().get("connection_id");
    assertThat(connectionId).startsWith("bolt-");
    return connectionId;
  }

  /** The {@code connectionId} SHOW TRANSACTIONS reports for the statement {@code bolt} itself is running: the SHOW. */
  private String listedConnectionId(final BoltWireConnection bolt) throws IOException {
    bolt.run(SHOW_OWN_CONNECTION, Map.of("db", getDatabaseName()));
    assertThat(bolt.readSummary().signature()).isEqualTo(BoltMessage.SUCCESS);
    bolt.pull(-1, -1);
    final BoltWireConnection.Summary pulled = bolt.readSummary();
    assertThat(pulled.signature()).isEqualTo(BoltMessage.SUCCESS);

    String connectionId = null;
    int own = 0;
    for (final Object record : pulled.records()) {
      final List<?> row = (List<?>) record;
      if (SHOW_OWN_CONNECTION.equals(row.get(1))) {
        connectionId = (String) row.get(0);
        own++;
      }
    }
    assertThat(own).as("the connection lists its own SHOW TRANSACTIONS exactly once: %s", pulled.records()).isEqualTo(1);
    return connectionId;
  }
}
