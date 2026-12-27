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
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.exception.ValueOutOfRangeException;
import com.arcadedb.schema.LocalProperty;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.TypeModifier;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ClusterCapabilityNotReadyException;
import com.arcadedb.server.TestServerHelper;
import org.apache.ratis.protocol.ClientId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Declaring a type modifier ({@code arcadedb_typeModifier}: varchar(n), numeric(p,s)) is refused while a peer has not advertised
 * {@link PeerCapabilities#TYPE_MODIFIER}: that peer, as leader, would store values the declaration forbids. With every peer
 * advertising it the declaration goes through, and removing one is never refused.
 */
class TypeModifierCapabilityTest {

  @TempDir
  Path tempDir;

  private LocalDatabase db;
  private FakeRaftHAServer raft;

  @AfterEach
  void tearDown() {
    if (db != null && db.isOpen())
      db.drop();
  }

  @Test
  void thisBuildAdvertisesTheCapability() {
    assertThat(PeerCapabilities.LOCAL).contains(PeerCapabilities.TYPE_MODIFIER);
  }

  @Test
  void aPeerWithoutTheCapabilityRefusesTheDeclarationAndNothingIsStored() {
    final RaftReplicatedDatabase replicated = replicated(List.of("peer-old"));

    assertThatThrownBy(() -> replicated.getSchema().getType("P").getProperty("name").setCustomValue(TypeModifier.CUSTOM_KEY, "5"))
        .isInstanceOf(ClusterCapabilityNotReadyException.class)
        .hasMessageContaining(PeerCapabilities.TYPE_MODIFIER)
        .hasMessageContaining("peer-old");

    assertThat(db.getSchema().getType("P").getProperty("name").getCustomValue(TypeModifier.CUSTOM_KEY)).isNull();
  }

  @Test
  void everyPeerWithTheCapabilityAcceptsTheDeclaration() {
    final RaftReplicatedDatabase replicated = replicated(List.of());

    replicated.getSchema().getType("P").getProperty("name").setCustomValue(TypeModifier.CUSTOM_KEY, "5");

    assertThat(db.getSchema().getType("P").getProperty("name").getCustomValue(TypeModifier.CUSTOM_KEY)).isEqualTo("5");
  }

  @Test
  void creatingAPropertyChecksAnUnavailablePeerBeforeTheSchemaWriteLock() {
    replicated(List.of("peer-old"));
    raft.on("peersMissingCapabilityNow", args -> {
      assertThat(db.isWriteLockedByCurrentThread()).as("peer probe holds the database write lock").isFalse();
      return List.of("peer-old");
    });
    assertThatThrownBy(() -> db.command("sql", "CREATE PROPERTY P.label STRING CUSTOM arcadedb_typeModifier = '5'"))
        .hasStackTraceContaining("peer-old");
    assertThat(db.getSchema().getType("P").existsProperty("label")).isFalse();
  }

  @Test
  void alteringAPropertyInAScriptProbesOutsideTheSchemaWriteLock() {
    replicated(List.of("peer-old"));
    raft.on("peersMissingCapabilityNow", args -> {
      assertThat(db.isWriteLockedByCurrentThread()).as("script holds the database write lock").isFalse();
      return List.of("peer-old");
    });
    assertThatThrownBy(() -> db.command("sqlscript", """
        CREATE PROPERTY P.label STRING;
        ALTER PROPERTY P.label CUSTOM arcadedb_typeModifier = '5';
        """)).hasStackTraceContaining("peer-old");
    assertThat(db.getSchema().getType("P").getProperty("label").getCustomValue(TypeModifier.CUSTOM_KEY)).isNull();
  }

  @Test
  void lateOverflowOnTheLeaderKeepsTheValidationException() {
    db = (LocalDatabase) new DatabaseFactory(tempDir.resolve("tm").toString()).create();
    db.command("sql", "CREATE DOCUMENT TYPE P");
    db.command("sql", "CREATE PROPERTY P.price DECIMAL CUSTOM arcadedb_typeModifier = '5,2'");
    db.begin();
    final var rid = db.newDocument("P").set("price", 0).save().getIdentity();
    db.commit();
    final RaftReplicatedDatabase leader = replicated(List.of());
    leader.begin();
    final var record = leader.lookupByRID(rid, true).asDocument().modify();
    record.set("price", 1).save();
    record.set("price", 1000);
    assertThatThrownBy(leader::commit).isInstanceOf(ValueOutOfRangeException.class);
    assertThat(leader.isTransactionActive()).isFalse();
  }

  @Test
  void settingAnUnchangedLimitDoesNotNeedThePeersAgain() {
    replicated(List.of()).getSchema().getType("P").getProperty("name").setCustomValue(TypeModifier.CUSTOM_KEY, "5");
    final var property = replicated(List.of("peer-old")).getSchema().getType("P").getProperty("name");
    assertThat(property.setCustomValue(TypeModifier.CUSTOM_KEY, "5")).isEqualTo("5");
    final LocalProperty local = (LocalProperty) db.getSchema().getType("P").getProperty("name");
    local.setCustomValues(Map.of(TypeModifier.CUSTOM_KEY, "5", "other", "value"), null);
    assertThat(local.getCustomValue("other")).isEqualTo("value");
    assertThatThrownBy(() -> local.setCustomValues(Map.of(TypeModifier.CUSTOM_KEY, "6"), null))
        .isInstanceOf(ClusterCapabilityNotReadyException.class);
    assertThatThrownBy(() -> property.setCustomValue(TypeModifier.CUSTOM_KEY, "6"))
        .isInstanceOf(ClusterCapabilityNotReadyException.class);
    assertThat(property.getCustomValue(TypeModifier.CUSTOM_KEY)).isEqualTo("5");
  }

  @Test
  void removingADeclarationIsNeverRefused() {
    final RaftReplicatedDatabase declared = replicated(List.of());
    declared.getSchema().getType("P").getProperty("name").setCustomValue(TypeModifier.CUSTOM_KEY, "5");

    final RaftReplicatedDatabase oldPeerPresent = replicated(List.of("peer-old"));
    oldPeerPresent.getSchema().getType("P").getProperty("name").setCustomValue(TypeModifier.CUSTOM_KEY, null);

    assertThat(db.getSchema().getType("P").getProperty("name").getCustomValue(TypeModifier.CUSTOM_KEY)).isNull();
  }

  /**
   * A follower takes the schema the leader published, through the incremental refresh or the full load. Neither asks for the capabilities
   * again: a peer that stopped answering after the declaration must not make a follower refuse, or lose, what the cluster agreed on.
   */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aFollowerAppliesAReplicatedDeclarationWithoutAskingThePeersAgain(final boolean incremental) throws Exception {
    replicated(List.of()).getSchema().getType("P").getProperty("name").setCustomValue(TypeModifier.CUSTOM_KEY, "5");
    final JSONObject published = db.getSchema().getEmbedded().toJSON();
    replicated(List.of()).getSchema().getType("P").getProperty("name").setCustomValue(TypeModifier.CUSTOM_KEY, null);

    replicated(List.of("peer-old"));
    final LocalSchema schema = db.getSchema().getEmbedded();
    schema.update(published);
    if (incremental)
      assertThat(schema.tryLoadIncremental(ComponentFile.MODE.READ_WRITE, null, Set.of())).isNull();
    else
      schema.load(ComponentFile.MODE.READ_WRITE, true);

    assertThat(db.getSchema().getType("P").getProperty("name").getCustomValue(TypeModifier.CUSTOM_KEY)).isEqualTo("5");
    assertThatThrownBy(() -> db.transaction(() -> db.newDocument("P").set("name", "longer than five").save()))
        .hasMessageContaining("too long");
  }

  private RaftReplicatedDatabase replicated(final List<String> peersMissingTheCapability) {
    if (db == null) {
      db = (LocalDatabase) new DatabaseFactory(tempDir.resolve("tm").toString()).create();
      db.command("sql", "CREATE DOCUMENT TYPE P");
      db.command("sql", "CREATE PROPERTY P.name STRING");
    }
    final ArcadeStateMachine stateMachine = new ArcadeStateMachine() {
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
    raft = FakeRaftHAServer.detached().stateMachine(stateMachine).leader(true).currentTerm(7L)
        .transactionBroker(new FakeRaftTransactionBroker()).returns("peersMissingCapabilityNow", peersMissingTheCapability);
    stateMachine.setRaftHAServer(raft);
    final ArcadeDBServer server = TestServerHelper.unstartedServer();
    return new RaftReplicatedDatabase(server, db, raft);
  }
}
