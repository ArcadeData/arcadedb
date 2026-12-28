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
package com.arcadedb.server.ha.raft;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A principal that holds less than the user of its name writes on a replica with the permissions it has there: its statements run on
 * the replica, and a schema change is asked to the leader only when the principal may make it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
@Tag("slow")
class HaNarrowedUserOnReplicaIT extends BaseRaftHATest {
  @Override
  protected int getServerCount() {
    return 3;
  }

  @Test
  void aNarrowedUserWritesOnAReplicaWithItsOwnPermissions() {
    final int leader = requireLeaderIndex();
    final int replica = firstFollowerOf(leader);
    final Database leaderDb = getServerDatabase(leader, getDatabaseName());
    leaderDb.getSchema().createVertexType("Known").createProperty("id", Integer.class);
    leaderDb.command("sql", "CREATE INDEX ON Known (id) UNIQUE").close();
    waitForAllServers();

    final Database db = getServerDatabase(replica, getDatabaseName());

    // No schema change, by any language, inside the transaction of a tool call or with none
    for (final boolean block : new boolean[] { true, false }) {
      refused(db, block, "opencypher", "CREATE (n:Fresh {id: 1})");
      refused(db, block, "opencypher", "MERGE (n:Fresh:Second {id: 1})");
      refused(db, block, "opencypher", "DROP INDEX `Known[id]`");
      refused(db, block, "opencypher", "CALL apoc.do.when(true, 'DROP INDEX `Known[id]`', '')");
      refused(db, block, "opencypher", "CALL apoc.do.when(true, 'CREATE (n:Fresh {id: 1})', '')");
      refused(db, block, "sql", "SELECT ensureLabelTypes(['Fresh','Second'])");
      refused(db, block, "sql", "CREATE VERTEX TYPE Fresh");
      refused(db, block, "sqlscript", "SELECT ensureLabelTypes(['Fresh','Second']);");
      refused(db, block, "sqlscript", "CREATE VERTEX TYPE Fresh; INSERT INTO Fresh SET id = 1;");
      refused(db, block, "sqlscript", "BEGIN; INSERT INTO Known SET id = 99; COMMIT; SELECT ensureLabelTypes(['Fresh','Second']);",
          "DELETE FROM Known WHERE id = 99");
    }

    // What changes no schema works
    run(db, false, true, "opencypher", "CREATE (n:Known {id: 1})");
    run(db, false, true, "sql", "INSERT INTO Known SET id = 2");
    run(db, false, true, "sqlscript", "LET a = INSERT INTO Known SET id = 3; UPDATE Known SET seen = true WHERE id = 3; RETURN $a;");
    run(db, false, true, "opencypher", "MERGE (n:Known {id: 1}) SET n.seen = true");
    run(db, false, false, "sqlscript", "BEGIN; INSERT INTO Known SET id = 4; COMMIT;");

    // With the right to change the schema, the leader makes the types
    run(db, true, true, "opencypher", "CREATE (n:Allowed {id: 1})");
    run(db, true, true, "sql", "CREATE DOCUMENT TYPE AllowedToo");
    run(db, true, true, "sqlscript", "CREATE DOCUMENT TYPE AllowedInScript; INSERT INTO AllowedInScript SET id = 1;");

    // Each batch of this one is a transaction of its own
    refused(db, false, "opencypher", "UNWIND [1] AS i CALL { WITH i CREATE (:Fresh {id: i}) } IN TRANSACTIONS");
    run(db, false, false, "opencypher", "UNWIND [5] AS i CALL { WITH i CREATE (:Known {id: i}) } IN TRANSACTIONS");
    run(db, true, false, "opencypher", "UNWIND [1] AS i CALL { WITH i CREATE (:InBatches {id: i}) } IN TRANSACTIONS");

    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++) {
      final Database copy = getServerDatabase(i, getDatabaseName());
      final Schema schema = copy.getSchema();
      assertThat(schema.existsType("Fresh")).as("server %d", i).isFalse();
      assertThat(schema.existsType("Second")).as("server %d", i).isFalse();
      assertThat(schema.existsIndex("Known[id]")).as("server %d", i).isTrue();
      assertThat(schema.existsType("AllowedToo")).as("server %d", i).isTrue();
      assertThat(copy.countType("Known", true)).as("server %d", i).isEqualTo(5L);
      assertThat(copy.countType("Allowed", true)).as("server %d", i).isEqualTo(1L);
      assertThat(copy.countType("InBatches", true)).as("server %d", i).isEqualTo(1L);
      assertThat(copy.countType("AllowedInScript", true)).as("server %d", i).isEqualTo(1L);
    }
  }

  private void refused(final Database db, final boolean block, final String language, final String command, final String... cleanUp) {
    assertThatThrownBy(() -> run(db, false, block, language, command)).as("%s: %s", language, command)
        .hasStackTraceContaining("not allowed to update schema");
    for (final String statement : cleanUp)
      run(db, false, true, "sql", statement);
  }

  private void run(final Database db, final boolean schemaAllowed, final boolean block, final String language, final String command) {
    final DatabaseInternal internal = (DatabaseInternal) db;
    DatabaseContext.INSTANCE.init(internal).setCurrentUser(new NarrowedUser(
        getServer(0).getSecurity().getUser("root").getDatabaseUser(db), schemaAllowed));
    try {
      if (block)
        db.transaction(() -> {
          internal.getTransaction().setImplicit(true);
          internal.getTransaction().setEndedAsOneBlock(true);
          drain(db.command(language, command));
        });
      else
        drain(db.command(language, command));
    } finally {
      if (db.isTransactionActive())
        db.rollback();
      DatabaseContext.INSTANCE.removeContext(internal.getDatabasePath());
    }
  }

  private static void drain(final ResultSet resultSet) {
    try (resultSet) {
      while (resultSet.hasNext())
        resultSet.next();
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
