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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONObject;
import org.assertj.core.api.ThrowableAssert;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The schema document has to fit one Raft entry: a change that grows it past that is refused before it is applied, and the cluster
 * goes on. The entry size is lowered here so that a few hundred KB of custom values are enough.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SchemaDocumentSizeHATest extends BaseRaftHATest {
  private static final int    ENTRY_CAP = 256 * 1024;
  private static final String CHUNK     = "x".repeat(20_000);

  @Override
  protected int getServerCount() {
    return 2;
  }

  @Override
  protected void populateDatabase() {
  }

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    config.setValue(GlobalConfiguration.HA_APPEND_BUFFER_SIZE, "256KB");
    config.setValue(GlobalConfiguration.HA_WRITE_BUFFER_SIZE, "512KB");
  }

  @Test
  void aChangeTheDocumentHasNoRoomForIsRefusedBeforeItIsApplied() throws Exception {
    final int leaderIndex = requireLeaderIndex();
    final Database leader = getServerDatabase(leaderIndex, getDatabaseName());
    final DocumentType type = leader.getSchema().createDocumentType("Doc");
    final Property property = type.createProperty("name", Type.STRING);

    // One value larger than an entry
    final String large = "x".repeat(ENTRY_CAP + 1_000);
    assertThatThrownBy(() -> type.setCustomValue("large", large)).isInstanceOf(SchemaException.class)
        .hasMessageContaining("schema document").hasMessageContaining("arcadedb.ha.appendBufferSize");
    assertThatThrownBy(() -> property.setDefaultValue("'" + large + "'")).isInstanceOf(SchemaException.class);
    assertThatThrownBy(() -> leader.command("sql", "ALTER TYPE Doc CUSTOM large = '" + large + "'")).isInstanceOf(SchemaException.class);
    assertThat(type.getCustomKeys()).isEmpty();
    assertThat(property.getDefaultValue()).isNull();

    // Several smaller ones: each fits an entry, the document they make does not
    int accepted = 0;
    SchemaException refusal = null;
    while (refusal == null && accepted < 100)
      try {
        type.setCustomValue("k" + accepted, CHUNK);
        ++accepted;
      } catch (final SchemaException e) {
        refusal = e;
      }
    assertThat(refusal).isNotNull();
    assertThat(accepted).isBetween(5, 11);
    assertThat(type.getCustomKeys()).hasSize(accepted);
    assertThat(documentSize(leader)).isLessThanOrEqualTo(RaftReplicatedDatabase.maxSchemaDocumentSize(ENTRY_CAP));

    // Several changes under one session are asked one by one: the ones before the refusal are kept
    final LocalSchema schema = leader.getSchema().getEmbedded();
    assertThatThrownBy(() -> schema.recordTypeAlteration(type, Map.of(), () -> {
      type.setCustomValue("small", "y");
      type.setCustomValue("more", CHUNK + CHUNK);
    })).isInstanceOf(SchemaException.class);
    assertThat(type.getCustomKeys()).contains("small").doesNotContain("more");

    // The leader is still the one, its copy is served, and the followers hold the same schema
    requireHealthy(leaderIndex);
    assertThat(findLeaderIndex()).isEqualTo(leaderIndex);
    assertClusterConsistency();

    // A smaller change goes on, as whole document too, which is what the first change of a new leader and a compaction send
    getServer(leaderIndex).getConfiguration().setValue(GlobalConfiguration.HA_SCHEMA_DELTA, false);
    type.setCustomValue("small", "z");
    leader.getSchema().createDocumentType("Other");

    // and removing makes room again
    type.setCustomValue("k0", null);
    type.setCustomValue("again", CHUNK);

    requireHealthy(leaderIndex);
    assertClusterConsistency();
    final int expectedKeys = accepted + 1;
    testEachServer(serverIndex -> {
      final DocumentType replicated = getServerDatabase(serverIndex, getDatabaseName()).getSchema().getType("Doc");
      assertThat(replicated.getCustomKeys()).as("server %d", serverIndex).hasSize(expectedKeys).contains("again", "small");
      assertThat(getServerDatabase(serverIndex, getDatabaseName()).getSchema().existsType("Other")).isTrue();
    });
  }

  @Test
  void aDocumentTooLargeToSendWholeIsNotSentWhole() throws Exception {
    final int leaderIndex = requireLeaderIndex();
    final Database leader = getServerDatabase(leaderIndex, getDatabaseName());
    final DocumentType type = leader.getSchema().createDocumentType("Doc");
    type.setCustomValue("a", CHUNK);
    type.setCustomValue("b", CHUNK);
    final RaftReplicatedDatabase replicated = (RaftReplicatedDatabase) ((DatabaseInternal) leader).getWrappedDatabaseInstance();

    // Such a document predates the limit, or a smaller entry size: the padding stands for what it holds
    padSchemaFile(leader);
    final AtomicBoolean compacted = new AtomicBoolean();
    assertThat(replicated.runWithCompactionReplication(() -> {
      compacted.set(true);
      return true;
    })).isFalse();
    assertThat(compacted).as("the compaction does not start").isFalse();

    // Its deltas still publish: it cannot grow, and what shrinks it goes through
    assertThatThrownBy(() -> type.setCustomValue("c", CHUNK)).isInstanceOf(SchemaException.class);
    type.setCustomValue("a", null);
    assertThat(type.getCustomKeys()).containsExactly("b");

    // With no delta to send, a change is refused before it is applied
    getServer(leaderIndex).getConfiguration().setValue(GlobalConfiguration.HA_SCHEMA_DELTA, false);
    padSchemaFile(leader);
    assertThatThrownBy(() -> type.setCustomValue("small", "x")).isInstanceOf(SchemaException.class);
    assertThatThrownBy(() -> type.setCustomValue("b", "x")).isInstanceOf(SchemaException.class);
    assertThat(type.getCustomValue("b")).isEqualTo(CHUNK);

    requireHealthy(leaderIndex);
    assertThat(findLeaderIndex()).isEqualTo(leaderIndex);
    // The change is committed when it returns, and the follower applies it a moment later
    for (int i = 0; i < getServerCount(); i++)
      assertThat(awaitReplicationIsCompleted(i)).as("server %d caught up", i).isTrue();
    testEachServer(serverIndex -> assertThat(getServerDatabase(serverIndex, getDatabaseName()).getSchema().getType("Doc").getCustomKeys())
        .as("server %d", serverIndex).containsExactly("b"));
  }

  @Test
  void everyMemberOfTheDocumentCountsWhateverDefinesIt() throws Exception {
    final int leaderIndex = requireLeaderIndex();
    final Database leader = getServerDatabase(leaderIndex, getDatabaseName());
    final DocumentType type = leader.getSchema().createDocumentType("Doc");
    final Property property = type.createProperty("name", Type.STRING);
    final String large = "x".repeat(ENTRY_CAP);
    final LocalSchema schema = leader.getSchema().getEmbedded();
    final long before = schema.getVersion();

    refused(() -> leader.command("sql", "DEFINE FUNCTION lib.f \"return '" + large + "'\" LANGUAGE sql"));
    refused(() -> leader.command("sql", "CREATE TRIGGER trg BEFORE CREATE ON TYPE Doc EXECUTE SQL \"SELECT '" + large + "'\""));
    refused(() -> leader.command("sql", "CREATE MATERIALIZED VIEW view AS SELECT name FROM Doc WHERE name <> '" + large + "'"));
    refused(() -> leader.getSchema().setDateFormat("yyyy-MM-dd '" + large + "'"));
    refused(() -> schema.setExtension("ext", new JSONObject().put("k", large)));
    refused(() -> property.setRegexp(large));
    refused(() -> type.setAliases(Set.of(large)));
    refused(() -> type.createProperty(large, Type.STRING));
    assertThat(schema.getVersion()).as("nothing was saved").isEqualTo(before);

    // An aggregate repeats the name of its bucket column in the index of every bucket
    leader.command("sql", "CREATE TIMESERIES TYPE Sample TIMESTAMP ts TAGS (sensor STRING) FIELDS (value DOUBLE)");
    final String alias = "b".repeat(20_000);
    refused(() -> leader.command("sql", "CREATE CONTINUOUS AGGREGATE agg AS SELECT ts.timeBucket('1h', ts) AS " + alias
        + ", avg(value) AS mean FROM Sample GROUP BY " + alias));
    assertThat(leader.getSchema().existsType("agg")).isFalse();

    requireHealthy(leaderIndex);
    assertThat(findLeaderIndex()).isEqualTo(leaderIndex);
    leader.getSchema().createDocumentType("After");
    assertClusterConsistency();
  }

  @Test
  void anIndexIsRebuiltWithNoRoomLeftAndAFailedDropFreesNone() throws Exception {
    final int leaderIndex = requireLeaderIndex();
    final Database leader = getServerDatabase(leaderIndex, getDatabaseName());
    final DocumentType type = leader.getSchema().createDocumentType("Doc", 4);
    type.createProperty("name", Type.STRING);
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "name");
    leader.command("sql", "CREATE EDGE TYPE Rel UNIQUE");
    leader.transaction(() -> leader.newDocument("Doc").set("name", "a").save());
    fill(type);

    leader.command("sql", "REBUILD INDEX `Doc[name]`");
    leader.command("sql", "REBUILD INDEX *");
    assertThat(leader.query("sql", "SELECT FROM Doc WHERE name = 'a'").stream().count()).isEqualTo(1);

    // The index of a UNIQUE edge type is not dropped alone: each refusal leaves the document as large as it was
    final String ofTheEdges = leader.getSchema().getType("Rel").getAllIndexes(false).iterator().next().getName();
    for (int i = 0; i < 100; i++)
      assertThatThrownBy(() -> leader.getSchema().dropIndex(ofTheEdges)).isInstanceOf(RuntimeException.class);
    refused(() -> type.setCustomValue("more", CHUNK));
    assertThat(documentSize(leader)).isLessThanOrEqualTo(RaftReplicatedDatabase.maxSchemaDocumentSize(ENTRY_CAP));

    // More buckets repeat the definitions of the indexes the type has
    refused(() -> leader.getSchema().buildDocumentType().withName("Doc").withTotalBuckets(32).withIgnoreIfExists(true).create());
    assertThat(type.getBuckets(false)).hasSize(4);

    requireHealthy(leaderIndex);
    assertThat(findLeaderIndex()).isEqualTo(leaderIndex);
    assertClusterConsistency();
  }

  /** Custom values up to the last KB the document has room for. */
  private static void fill(final DocumentType type) {
    int key = 0;
    for (int size = CHUNK.length(); size >= 1_000; )
      try {
        type.setCustomValue("fill" + key, "x".repeat(size));
        ++key;
      } catch (final SchemaException e) {
        size /= 2;
      }
  }

  private static void refused(final ThrowableAssert.ThrowingCallable change) {
    assertThatThrownBy(change).isInstanceOf(SchemaException.class).hasMessageContaining("schema document");
  }

  private static void padSchemaFile(final Database database) throws IOException {
    Files.writeString(Path.of(database.getDatabasePath(), LocalSchema.SCHEMA_FILE_NAME), " ".repeat(2 * ENTRY_CAP), StandardOpenOption.APPEND);
  }

  private void requireHealthy(final int leaderIndex) {
    assertThat(getRaftPlugin(leaderIndex).getRaftHAServer().getStateMachine().quarantineCause(getDatabaseName())).isNull();
  }

  private static long documentSize(final Database database) {
    return database.getSchema().getEmbedded().toJSON().toString().getBytes(StandardCharsets.UTF_8).length;
  }
}
