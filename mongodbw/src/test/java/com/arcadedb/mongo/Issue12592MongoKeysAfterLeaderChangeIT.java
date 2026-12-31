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
package com.arcadedb.mongo;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.server.ha.raft.BaseRaftHATest;
import com.mongodb.MongoClient;
import com.mongodb.MongoClientOptions;
import com.mongodb.MongoCredential;
import com.mongodb.ServerAddress;
import org.awaitility.Awaitility;
import org.bson.Document;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #12592 on a cluster: the unique index of a collection is built on the leader, and the node that becomes the leader next, which
 * only received it with a replicated schema, keeps the keys of what SQL writes too, before any MongoDB command reaches it.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
@Tag("slow")
class Issue12592MongoKeysAfterLeaderChangeIT extends BaseRaftHATest {
  private static final String COLLECTION = "issue12592";

  // One Mongo port per server, drawn free from the same ledger as the Raft ports
  private final int[] mongoPorts = allocateFixturePorts(3);

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    config.setValue(GlobalConfiguration.SERVER_PLUGINS.getKey(), "MongoDB:com.arcadedb.mongo.MongoDBProtocolPlugin");
    config.setValue(GlobalConfiguration.MONGO_PORT.getKey(), String.valueOf(mongoPorts[serverIndexOf(config)]));
  }

  @Override
  protected int getServerCount() {
    return 3;
  }

  @Test
  @Timeout(180)
  void theNextLeaderKeepsTheKeysOfWhatSqlWrites() {
    final int first = requireLeaderIndex();
    try (final MongoClient client = connect(first)) {
      client.getDatabase(getDatabaseName()).getCollection(COLLECTION).insertOne(new Document("_id", 1));
    }
    waitForReplicationIsCompleted(first);
    final int next = firstFollowerOf(first);
    waitForReplicationIsCompleted(next);

    getRaftPlugin(first).getRaftHAServer().transferLeadership(peerIdForIndex(next), 10_000);
    Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> findLeaderIndex() == next);

    insertWithSql(next, 2);
    assertThatThrownBy(() -> insertWithSql(next, 1)).isInstanceOf(DuplicatedKeyException.class);

    try (final MongoClient client = connect(next)) {
      assertThat(client.getDatabase(getDatabaseName()).getCollection(COLLECTION).find(new Document("_id", 2)).first()).isNotNull();
    }
  }

  private void insertWithSql(final int server, final int id) {
    final Database database = getServerDatabase(server, getDatabaseName());
    database.transaction(() -> database.command("sql", "INSERT INTO " + COLLECTION + " SET _id = ?", id).close());
  }

  private MongoClient connect(final int server) {
    return new MongoClient(new ServerAddress("localhost", mongoPorts[server]),
        MongoCredential.createPlainCredential("root", getDatabaseName(), DEFAULT_PASSWORD_FOR_TESTS.toCharArray()),
        MongoClientOptions.builder().serverSelectionTimeout(5000).build());
  }
}
