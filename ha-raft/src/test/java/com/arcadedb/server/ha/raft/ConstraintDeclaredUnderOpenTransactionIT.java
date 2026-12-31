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
import com.arcadedb.exception.ValidationException;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14770 on a cluster: a transaction open on the leader, and one open on a replica that receives the declaration of the constraint
 * by replication, are both refused when they commit records that violate it.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class ConstraintDeclaredUnderOpenTransactionIT extends BaseRaftHATest {
  private static final String TYPE_NAME = "Issue14770Doc";

  @Override
  protected int getServerCount() {
    return 2;
  }

  @Test
  void theCommitsOfTheLeaderAndOfTheReplicaAreRefused() throws Exception {
    final int leaderIndex = findLeaderIndex();
    assertThat(leaderIndex).isGreaterThanOrEqualTo(0);
    final int replicaIndex = leaderIndex == 0 ? 1 : 0;
    final Database leader = getServerDatabase(leaderIndex, getDatabaseName());
    final Database replica = getServerDatabase(replicaIndex, getDatabaseName());

    leader.getSchema().buildDocumentType().withName(TYPE_NAME).withTotalBuckets(1).create().createProperty("n", Type.INTEGER);
    leader.transaction(() -> leader.newDocument(TYPE_NAME).set("n", 5).save());
    waitForReplicationIsCompleted(replicaIndex);

    leader.begin();
    leader.newDocument(TYPE_NAME).set("n", 50).save();
    replica.begin();
    replica.newDocument(TYPE_NAME).set("n", 60).save();

    // From another thread: this one holds the two transactions open
    final Throwable[] failure = new Throwable[1];
    final Thread ddl = new Thread(() -> {
      try {
        leader.command("sql", "ALTER PROPERTY " + TYPE_NAME + ".n MAX 10").close();
      } catch (final Throwable e) {
        failure[0] = e;
      }
    });
    ddl.start();
    ddl.join(60_000);
    assertThat(ddl.isAlive()).isFalse();
    assertThat(failure[0]).isNull();
    waitForReplicationIsCompleted(replicaIndex);
    assertThat(replica.getSchema().getType(TYPE_NAME).getProperty("n").getMax()).isEqualTo("10");

    assertThatThrownBy(leader::commit).isInstanceOf(ValidationException.class);
    assertThatThrownBy(replica::commit).isInstanceOf(ValidationException.class);

    // What conforms is still accepted from both
    leader.transaction(() -> leader.newDocument(TYPE_NAME).set("n", 6).save());
    waitForReplicationIsCompleted(replicaIndex);
    replica.transaction(() -> replica.newDocument(TYPE_NAME).set("n", 7).save());
    waitForReplicationIsCompleted(replicaIndex);
    assertThat(storedRecords(leader)).isEqualTo(3);
    assertThat(storedRecords(replica)).isEqualTo(3);
    assertClusterConsistency();
  }

  private static long storedRecords(final Database database) {
    return database.query("sql", "SELECT count(@rid) AS total FROM " + TYPE_NAME).next().<Number>getProperty("total").longValue();
  }
}
