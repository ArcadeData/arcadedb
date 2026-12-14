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
package com.arcadedb.server.gremlin;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.driver.remote.DriverRemoteConnection;
import org.apache.tinkerpop.gremlin.process.traversal.AnonymousTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.server.channel.UnifiedChannelizer;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * {@link GremlinSessionRequestsIT} on a Gremlin Server configured with TinkerPop's {@code UnifiedChannelizer} (legal
 * outside production mode). That channelizer has its own session handling and does not use the operation processors: a
 * session is served to every user there, under the type access of their group.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GremlinSessionRequestsUnifiedIT extends GremlinSessionRequestsIT {
  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    config.setValue(GlobalConfiguration.SERVER_MODE, "development");
    config.setValue("gremlin.channelizer", UnifiedChannelizer.class.getName());
  }

  /** The requests of a session after the first one are queued to it: they run under the same type access. */
  @Test
  void laterRequestsOfASessionKeepTheTypeAccessOfTheUser() {
    createUsers();

    final Cluster cluster = createCluster(READER_USER, READER_PASSWORD);
    try {
      final GraphTraversalSource g = AnonymousTraversalSource.traversal()
          .withRemote(DriverRemoteConnection.using(cluster, getDatabaseName()));

      final GraphTraversalSource gtx = g.tx().begin();
      assertThat(gtx.V().hasLabel("Probe").count().next()).as("the first request of the session, a permitted read").isEqualTo(1L);
      assertThat(gtx.V().hasLabel("Probe").count().next()).as("a second permitted read").isEqualTo(1L);
      assertThat(catchThrowable(() -> gtx.addV("Probe").property("name", "added").iterate()))
          .as("A later request of the session must not write for a read-only user").hasStackTraceContaining(sessionWriteError());
    } finally {
      cluster.close();
    }

    assertProbeCount(1L);
  }

  @Override
  String sessionReadError() {
    return "User '" + DENIED_USER + "' is not allowed to";
  }

  @Override
  String sessionWriteError() {
    return "is not allowed to";
  }

  @Override
  String sessionIoError() {
    return "is not allowed to use the io() step";
  }
}
