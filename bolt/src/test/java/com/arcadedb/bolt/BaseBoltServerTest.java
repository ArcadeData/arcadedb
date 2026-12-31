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
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.ServerPlugin;

/**
 * Base for the tests that start the BOLT plugin. The plugin is started on a port drawn by
 * {@link #allocateFreePorts(int)}, below the ephemeral range (issue #16324), and every test must connect to
 * {@link #getServerBoltPort()} rather than to 7687: anything already listening on the production default (a
 * developer's own Neo4j or ArcadeDB, a second concurrent build, another agent) used to fail the module at
 * {@code @BeforeEach} or, worse, answer the test's connections (issue #8209).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public abstract class BaseBoltServerTest extends BaseGraphServerTest {

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    // After resetAll(), which super.setTestConfiguration() runs: set earlier the value would be discarded before the
    // server reads it. A subclass that needs a fixed port sets its own after calling this method.
    // Not 0: an ephemeral port may be shared with another program listening on 127.0.0.1, which then gets the client.
    GlobalConfiguration.BOLT_PORT.setValue(allocateFreePorts(1)[0]);
  }

  /**
   * The BOLT port the first server ACTUALLY bound.
   */
  protected int getServerBoltPort() {
    return getServerBoltPort(0);
  }

  /**
   * The BOLT port server {@code serverIndex} ACTUALLY bound, the counterpart of
   * {@link BaseGraphServerTest#getServerHttpPort(int)}.
   */
  protected int getServerBoltPort(final int serverIndex) {
    return getServerBoltPort(getServer(serverIndex));
  }

  /**
   * {@code bolt://localhost:<the port the first server actually bound>}.
   */
  protected String getServerBoltUrl() {
    return "bolt://localhost:" + getServerBoltPort();
  }

  /**
   * @throws IllegalStateException when the server is not started or does not run the BOLT plugin, because there is
   *                               no port to answer with and a guess would reintroduce the defect this method exists
   *                               to remove
   */
  static int getServerBoltPort(final ArcadeDBServer server) {
    if (server != null)
      for (final ServerPlugin plugin : server.getPlugins())
        if (plugin instanceof BoltProtocolPlugin bolt && bolt.getPort() > 0)
          return bolt.getPort();
    throw new IllegalStateException("The BOLT plugin is not listening: it has not bound a port, so there is none to address");
  }
}
