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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.server.ha.raft.BaseRaftHATest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A Gremlin write of a principal that holds less than the user of its name runs on the replica it was sent to, with the permissions of
 * the principal.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GremlinNarrowedUserOnReplicaIT extends BaseRaftHATest {
  @Override
  protected int getServerCount() {
    return 3;
  }

  @Test
  @Timeout(180)
  void aNarrowedUserAddsVerticesOfTheTypesThatExist() {
    final int leader = requireLeaderIndex();
    getServerDatabase(leader, getDatabaseName()).getSchema().createVertexType("Known");
    waitForAllServers();
    final Database db = getServerDatabase(firstFollowerOf(leader), getDatabaseName());

    // With the transaction of a tool call, which ends as one block, and with a plain one
    for (final boolean asOneBlock : new boolean[] { true, false }) {
      assertThatThrownBy(() -> run(db, false, asOneBlock, "g.addV('Fresh').property('id', 1)"))
          .hasStackTraceContaining("not allowed to update schema");
      run(db, false, asOneBlock, "g.addV('Known').property('id', 1)");
    }
    run(db, true, true, "g.addV('Allowed').property('id', 1)");

    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++) {
      final Database copy = getServerDatabase(i, getDatabaseName());
      assertThat(copy.getSchema().existsType("Fresh")).as("server %d", i).isFalse();
      assertThat(copy.countType("Known", true)).as("server %d", i).isEqualTo(2L);
      assertThat(copy.countType("Allowed", true)).as("server %d", i).isEqualTo(1L);
    }
  }

  private void run(final Database db, final boolean schemaAllowed, final boolean asOneBlock,
      final String command) {
    final DatabaseInternal internal = (DatabaseInternal) db;
    DatabaseContext.INSTANCE.init(internal).setCurrentUser(new NarrowedUser(
        getServer(0).getSecurity().getUser("root").getDatabaseUser(db), schemaAllowed));
    try {
      db.transaction(() -> {
        internal.getTransaction().setEndedAsOneBlock(asOneBlock);
        try (final ResultSet resultSet = db.command("gremlin", command)) {
          while (resultSet.hasNext())
            resultSet.next();
        }
      });
    } finally {
      DatabaseContext.INSTANCE.removeContext(internal.getDatabasePath());
    }
  }

  /** A user of the server that holds only a part of its permissions here. */
  private record NarrowedUser(SecurityDatabaseUser user, boolean schema) implements SecurityDatabaseUser {
    @Override
    public boolean isNarrowed() {
      return true;
    }

    @Override
    public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
      return (schema || access != DATABASE_ACCESS.UPDATE_SCHEMA) && user.requestAccessOnDatabase(access);
    }

    @Override
    public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
      return user.requestAccessOnFile(fileId, access);
    }

    @Override
    public boolean requestAccessOnType(final String typeName, final ACCESS access) {
      return user.requestAccessOnType(typeName, access);
    }

    @Override
    public String getName() {
      return user.getName();
    }

    @Override
    public long getResultSetLimit() {
      return user.getResultSetLimit();
    }

    @Override
    public long getReadTimeout() {
      return user.getReadTimeout();
    }
  }
}
