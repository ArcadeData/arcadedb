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

import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.ProtocolContext;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.server.TestServerHelper;
import org.apache.ratis.protocol.ClientId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A leader whose schema change could not be published keeps the change in its own schema until its resync discards it. A retry of
 * the same DDL with {@code IF NOT EXISTS} (or {@code IF EXISTS}) finds the unpublished change already there, runs no schema
 * session, and answers success: an acknowledged DDL that the resync then removes from the whole cluster.
 */
class LeaderDdlAfterUnpublishedChangeTest {
  @TempDir
  Path tempDir;

  private LocalDatabase      db;
  private ArcadeStateMachine stateMachine;

  @BeforeEach
  void setUp() {
    db = (LocalDatabase) new DatabaseFactory(tempDir.resolve("unpublishedDdl").toString()).create();
    stateMachine = new ArcadeStateMachine() {
      @Override
      DatabaseInternal databaseFor(final String databaseName) {
        return db;
      }

      @Override
      ClientId localClientId() {
        return null;
      }

      @Override
      long currentRaftTerm() {
        return 7L;
      }
    };
    db.getSchema().createDocumentType("Doc");
    ProtocolContext.set("http");
  }

  @AfterEach
  void tearDown() {
    ProtocolContext.clear();
    if (db != null && db.isOpen())
      db.drop();
  }

  @Test
  void aRetryOfTheRefusedDdlIsRefusedNotAnsweredFromTheUnpublishedSchema() {
    final String ddl = "CREATE PROPERTY Doc.f IF NOT EXISTS STRING";
    final RaftReplicatedDatabase replicated = replicated(leader(new FakeRaftTransactionBroker().fails("replicateSchema",
        new NeedRetryException("The Raft leader refused the entry before appending it: it is stepping down"))));

    assertThatThrownBy(() -> replicated.command("sql", ddl)).hasStackTraceContaining("stepping down");
    assertThat(stateMachine.quarantineCause(db.getName())).isEqualTo(DivergenceCause.UNPUBLISHED_SCHEMA_CHANGE);
    assertThat(db.getSchema().getType("Doc").existsProperty("f")).as("the change is in this node's schema only").isTrue();

    assertThatThrownBy(() -> replicated.command("sql", ddl)).as("the retry must not be acknowledged").isInstanceOf(NeedRetryException.class);
    assertThatThrownBy(() -> replicated.command("sql", "CREATE PROPERTY Doc.f STRING")).isInstanceOf(NeedRetryException.class);
    assertThatThrownBy(() -> replicated.command("sql", "DROP PROPERTY Doc.nothing IF EXISTS")).isInstanceOf(NeedRetryException.class);
  }

  @Test
  void aReadIsStillServedWhileTheSchemaChangeIsUnpublished() {
    final RaftReplicatedDatabase replicated = replicated(leader(new FakeRaftTransactionBroker().fails("replicateSchema",
        new NeedRetryException("The Raft leader refused the entry before appending it: it is stepping down"))));
    assertThatThrownBy(() -> replicated.command("sql", "CREATE PROPERTY Doc.f IF NOT EXISTS STRING"));

    try (final ResultSet rs = replicated.query("sql", "SELECT FROM schema:types")) {
      assertThat(rs.hasNext()).isTrue();
    }
  }

  @Test
  void aDdlOnALeaderWithNothingUnpublishedStaysIdempotent() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final RaftReplicatedDatabase replicated = replicated(leader(broker));

    replicated.command("sql", "CREATE PROPERTY Doc.f IF NOT EXISTS STRING").close();
    final int published = broker.calls("replicateSchema").size();
    replicated.command("sql", "CREATE PROPERTY Doc.f IF NOT EXISTS STRING").close();

    assertThat(db.getSchema().getType("Doc").existsProperty("f")).isTrue();
    assertThat(published).as("the first one published").isEqualTo(1);
    assertThat(broker.calls("replicateSchema")).as("the second one is a no-op").hasSize(published);
    assertThat(stateMachine.isDatabaseDiverged(db.getName())).isFalse();
  }

  private FakeRaftHAServer leader(final FakeRaftTransactionBroker broker) {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached().stateMachine(stateMachine).leader(true).currentTerm(7L)
        .transactionBroker(broker);
    stateMachine.setRaftHAServer(raft);
    return raft;
  }

  private RaftReplicatedDatabase replicated(final FakeRaftHAServer raft) {
    return new RaftReplicatedDatabase(TestServerHelper.unstartedServer(), db, raft);
  }
}
