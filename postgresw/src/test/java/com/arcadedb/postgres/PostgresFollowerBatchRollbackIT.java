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
package com.arcadedb.postgres;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.server.ha.raft.BaseRaftHATest;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Issue #13760: the statements an extended-protocol pipeline sends up to one Sync are one implicit transaction (#7775), so a JDBC
 * batch whose last statement fails leaves nothing behind. On an HA follower each write of the block was forwarded to the leader and
 * committed there as a request of its own, out of reach of the rollback at Sync: the same failed batch kept the writes before the
 * failure or not depending on the node the client reached.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
@Tag("slow")
class PostgresFollowerBatchRollbackIT extends BaseRaftHATest {
  private final int[] postgresPorts = allocateFixturePorts(3);

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    config.setValue(GlobalConfiguration.SERVER_PLUGINS.getKey(), "Postgres:com.arcadedb.postgres.PostgresProtocolPlugin");
    config.setValue(GlobalConfiguration.POSTGRES_PORT.getKey(), String.valueOf(postgresPorts[serverIndexOf(config)]));
  }

  @Override
  protected int getServerCount() {
    return 3;
  }

  /** The control: on the leader the batch already was one transaction. */
  @Test
  @Timeout(120)
  void aFailedBatchSentToTheLeaderCommitsNothing() throws Exception {
    assertFailedBatchCommitsNothing(requireLeaderIndex(), "LeaderBatch13760", "INSERT INTO LeaderBatch13760 SET id = ?");
  }

  // Regression: #13760
  @Test
  @Timeout(120)
  void aFailedBatchSentToAFollowerCommitsNothing() throws Exception {
    assertFailedBatchCommitsNothing(firstFollowerOf(requireLeaderIndex()), "FollowerBatch13760",
        "INSERT INTO FollowerBatch13760 SET id = ?");
  }

  // Regression: #13760
  /** A non-SQL portal reaches the replicated database's command() directly, not the parsed-statement arm: the same block holds it. */
  @Test
  @Timeout(120)
  void aFailedCypherBatchSentToAFollowerCommitsNothing() throws Exception {
    assertFailedBatchCommitsNothing(firstFollowerOf(requireLeaderIndex()), "CypherBatch13760",
        "{cypher}CREATE (:CypherBatch13760 {id: ?})");
  }

  // Regression: #13760
  /** A batch with no failure in it is committed by the Sync, through Raft, and so reaches every server. */
  @Test
  @Timeout(120)
  void aSuccessfulBatchSentToAFollowerReachesEveryServer() throws Exception {
    final int leader = requireLeaderIndex();
    final String type = "GoodBatch13760";
    createTypeWithOneRecord(leader, type);

    try (final Connection connection = connect(firstFollowerOf(leader));
        final PreparedStatement insert = connection.prepareStatement("INSERT INTO " + type + " SET id = ?")) {
      for (final int id : new int[] { 2, 3, 4 }) {
        insert.setInt(1, id);
        insert.addBatch();
      }
      insert.executeBatch();
    }

    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++)
      assertThat(idsOn(i, type)).as("ids on server %d", i).containsExactly(1, 2, 3, 4);
  }

  // Regression: #13760
  /**
   * An openCypher CREATE of a label no type exists for yet creates the type while it runs: a schema change a follower cannot make.
   * Running in the block, the type is created on the leader and the rows stay in the block (issue #10067's path).
   */
  @Test
  @Timeout(120)
  void aCypherBatchCreatingANewLabelOnAFollowerReachesEveryServer() throws Exception {
    final int leader = requireLeaderIndex();
    final String type = "NewLabel13760";
    assertThat(getServerDatabase(leader, getDatabaseName()).getSchema().existsType(type)).isFalse();

    try (final Connection connection = connect(firstFollowerOf(leader));
        final PreparedStatement create = connection.prepareStatement("{cypher}CREATE (:" + type + " {id: ?})")) {
      for (final int id : new int[] { 1, 2 }) {
        create.setInt(1, id);
        create.addBatch();
      }
      create.executeBatch();
    }

    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++)
      assertThat(idsOn(i, type)).as("ids on server %d", i).containsExactly(1, 2);
  }

  // Regression: #13760
  /**
   * A CALL { ... } IN TRANSACTIONS commits its batches itself and runs only in an implicit transaction (#11588): sent alone over the
   * extended protocol to a follower, it still runs and every batch reaches every server.
   */
  @Test
  @Timeout(120)
  void callInTransactionsSentToAFollowerStillRuns() throws Exception {
    final int leader = requireLeaderIndex();
    final String type = "CallInTx13760";
    final Database leaderDb = getServerDatabase(leader, getDatabaseName());
    leaderDb.command("sql", "CREATE VERTEX TYPE " + type);
    waitForAllServers();

    try (final Connection connection = connect(firstFollowerOf(leader));
        final PreparedStatement call = connection.prepareStatement(
            "{cypher}UNWIND range(1, 25) AS i CALL { WITH i CREATE (:" + type + " {i: i}) } IN TRANSACTIONS OF 10 ROWS")) {
      call.execute();
    }

    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++)
      try (final ResultSet rs = getServerDatabase(i, getDatabaseName()).query("sql", "SELECT count(*) AS c FROM " + type)) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).as("nodes on server %d", i).isEqualTo(25L);
      }
  }

  private void assertFailedBatchCommitsNothing(final int target, final String type, final String statement) throws Exception {
    createTypeWithOneRecord(requireLeaderIndex(), type);

    final Throwable failure;
    try (final Connection connection = connect(target); final PreparedStatement insert = connection.prepareStatement(statement)) {
      // Autocommit stays on. id 1 is taken, so the last statement of the batch breaks the unique index
      for (final int id : new int[] { 2, 3, 1 }) {
        insert.setInt(1, id);
        insert.addBatch();
      }
      failure = catchThrowable(insert::executeBatch);
    }
    assertThat(failure).isInstanceOf(SQLException.class);
    assertThat(((SQLException) failure).getSQLState()).isEqualTo("23505");

    waitForAllServers();
    final List<List<Integer>> ids = new ArrayList<>();
    for (int i = 0; i < getServerCount(); i++)
      ids.add(idsOn(i, type));
    assertThat(ids).as("ids on servers 0, 1, 2 after the failed batch").containsOnly(List.of(1));
  }

  private void createTypeWithOneRecord(final int leader, final String type) {
    final Database leaderDb = getServerDatabase(leader, getDatabaseName());
    leaderDb.command("sql", "CREATE VERTEX TYPE " + type);
    leaderDb.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
    leaderDb.command("sql", "CREATE INDEX ON " + type + " (id) UNIQUE");
    leaderDb.transaction(() -> leaderDb.command("sql", "INSERT INTO " + type + " SET id = 1"));
    waitForAllServers();
  }

  private Connection connect(final int serverIndex) throws SQLException {
    final Properties props = new Properties();
    props.setProperty("user", "root");
    props.setProperty("password", DEFAULT_PASSWORD_FOR_TESTS);
    props.setProperty("sslmode", "disable");
    props.setProperty("preferQueryMode", "extended"); // pgjdbc's default
    return DriverManager.getConnection("jdbc:postgresql://localhost:" + postgresPorts[serverIndex] + "/" + getDatabaseName(), props);
  }

  private List<Integer> idsOn(final int serverIndex, final String type) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = getServerDatabase(serverIndex, getDatabaseName()).query("sql", "SELECT id FROM " + type + " ORDER BY id")) {
      while (rs.hasNext())
        ids.add(rs.next().<Number>getProperty("id").intValue());
    }
    return ids;
  }
}
