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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.schema.ExternalBucketFiles;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #16279: a follower that keeps its external buckets in {@code arcadedb.externalPropertyBucketPath} takes a snapshot of the leader.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class SnapshotInstallExternalBucketsIT extends BaseRaftHATest {
  @TempDir
  private Path tier;

  @Override
  protected int getServerCount() {
    return 2;
  }

  @AfterEach
  void resetTheExternalPath() {
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.reset();
  }

  @Test
  @Timeout(180)
  void aFollowerWithTieredBucketsInstallsASnapshot() throws Exception {
    theFollowerTakesTheCopyOfTheLeader(true);
  }

  /** The directory of a database that is not registered is replaced, and its external buckets with it. */
  @Test
  @Timeout(180)
  void aFollowerAcquiresADatabaseOverALeftoverCopyWithTieredBuckets() throws Exception {
    theFollowerTakesTheCopyOfTheLeader(false);
  }

  private void theFollowerTakesTheCopyOfTheLeader(final boolean registered) throws Exception {
    final int leader = findLeaderIndex();
    assertThat(leader).isGreaterThanOrEqualTo(0);
    final int follower = (leader + 1) % getServerCount();
    final String name = getDatabaseName();
    final Database leaderDb = getServerDatabase(leader, name);
    leaderDb.getSchema().buildDocumentType().withName("Tiered").withTotalBuckets(1).create().createProperty("blob", Type.STRING)
        .setExternal(true);
    leaderDb.transaction(() -> leaderDb.newDocument("Tiered").set("blob", "first").save());
    assertClusterConsistency();

    final ArcadeDBServer server = getServer(follower);
    final Path directory = Path.of(((DatabaseInternal) server.getDatabaseForOperator(name)).getDatabasePath()).toAbsolutePath();
    moveTheExternalBucketToTheTier(server, directory);
    if (registered)
      assertThat(blobs(getServerDatabase(follower, name))).containsExactly("first");
    assertThat(bucketsIn(tier.resolve(name))).hasSize(1);

    final String leaderAddress = "localhost:" + getServer(leader).getHttpServer().getPort();
    final String token = getRaftPlugin(follower).getRaftHAServer().getClusterToken();
    final ThrowingCallable take = () -> {
      if (registered)
        SnapshotInstaller.install(name, directory.toString(), leaderAddress, null, token, server);
      else
        SnapshotInstaller.acquireNewDatabase(name, () -> leaderAddress, () -> null, token, server);
    };

    // THE VOLUME IS NOT THERE: REFUSED, AND NOTHING HAS CHANGED WHEN IT IS BACK
    Files.move(tier.resolve(name), tier.resolve("unmounted"));
    assertThatThrownBy(take).isInstanceOf(IOException.class).hasMessageContaining(tier.resolve(name).toString());
    Files.move(tier.resolve("unmounted"), tier.resolve(name));

    assertThatCode(take).doesNotThrowAnyException();

    assertThat(blobs(getServerDatabase(follower, name))).containsExactly("first");
    assertThat(bucketsIn(tier.resolve(name))).as("replaced by the bucket of the snapshot").isEmpty();
    assertThat(tier.resolve(name).resolve(SnapshotInstaller.SNAPSHOT_BACKUP_DIR)).doesNotExist();

    leaderDb.transaction(() -> leaderDb.newDocument("Tiered").set("blob", "second").save());
    assertClusterConsistency();
    assertThat(blobs(getServerDatabase(follower, name))).containsExactly("first", "second");
  }

  /** The servers of this JVM share the setting, so only the copy of the follower is given a tier, as a node that created it there has. */
  private void moveTheExternalBucketToTheTier(final ArcadeDBServer server, final Path directory) throws IOException {
    synchronized (server.getDatabasesLock()) {
      final DatabaseInternal open = server.getDatabaseForOperator(getDatabaseName());
      open.getEmbedded().close();
      server.removeDatabase(getDatabaseName());
      final Path external = Files.createDirectories(tier.resolve(getDatabaseName()));
      for (final String file : bucketsIn(directory))
        if (file.contains("_ext."))
          Files.move(directory.resolve(file), external.resolve(file));
      Files.writeString(directory.resolve(ExternalBucketFiles.RECORD_FILE_NAME),
          new JSONObject().put("directories", new JSONArray().put(external.toString())).toString());
      GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.setValue(tier.toString());
    }
  }

  private static List<String> blobs(final Database database) {
    return database.query("sql", "SELECT blob FROM Tiered ORDER BY @rid").stream().map(row -> row.<String>getProperty("blob")).toList();
  }

  private static List<String> bucketsIn(final Path directory) throws IOException {
    if (!Files.isDirectory(directory))
      return List.of();
    try (final Stream<Path> files = Files.list(directory)) {
      return files.map(file -> file.getFileName().toString()).filter(file -> file.endsWith(".bucket")).toList();
    }
  }
}
