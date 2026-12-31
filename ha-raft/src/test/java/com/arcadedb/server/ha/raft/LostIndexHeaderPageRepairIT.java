/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.server.ArcadeDBServer;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.File;
import java.io.RandomAccessFile;
import java.util.Collection;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16253 on a cluster: the leader lost the first page of an LSM_TREE index its followers hold whole. The repair of it, and its
 * drop, reach the followers as the drop and the creation of files, so every node ends with the same index and without the lost file.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class LostIndexHeaderPageRepairIT extends BaseRaftHATest {
  private static final String TYPE    = "Issue16253";
  private static final String INDEX   = "Issue16253[code]";
  private static final int    RECORDS = 50;

  @Override
  protected void populateDatabase() {
  }

  @ParameterizedTest
  @CsvSource({ "1,REBUILD INDEX `Issue16253[code]`", "3,REBUILD INDEX `Issue16253[code]`", "1,REBUILD INDEX *", "3,REBUILD INDEX *",
      "1,CHECK DATABASE FIX", "1,DROP INDEX `Issue16253[code]`", "3,DROP INDEX `Issue16253[code]`" })
  @Timeout(240)
  void theRepairOfTheLeaderReachesTheFollowers(final int buckets, final String statement) throws Exception {
    final int leaderIndex = findLeaderIndex();
    assertThat(leaderIndex).as("A Raft leader must be elected").isGreaterThanOrEqualTo(0);
    final Database created = getServerDatabase(leaderIndex, getDatabaseName());
    created.getSchema().buildDocumentType().withName(TYPE).withTotalBuckets(buckets).create().createProperty("code", Type.STRING);
    created.getSchema().getType(TYPE).createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "code");
    created.transaction(() -> {
      for (int i = 0; i < RECORDS; i++)
        created.newDocument(TYPE).set("code", "c" + i).save();
    });
    assertClusterConsistency();

    final String lostFile = loseTheFirstPageOn(leaderIndex);
    final Database leader = getServerDatabase(leaderIndex, getDatabaseName());
    assertThat(leader.command("sql", "CHECK DATABASE").next().<Collection<String>>getProperty("incompleteIndexes"))
        .containsExactly(INDEX);

    final Result result = leader.command("sql", statement).next();

    assertThat(result.<Object>getProperty("failedIndexes")).isNull();
    final boolean dropped = statement.startsWith("DROP");
    for (int i = 0; i < getServerCount(); i++) {
      waitForReplicationIsCompleted(i);
      final Database db = getServerDatabase(i, getDatabaseName());
      assertThat(db.getSchema().existsIndex(INDEX)).as("server %d", i).isEqualTo(!dropped);
      if (!dropped) {
        final TypeIndex index = (TypeIndex) db.getSchema().getIndexByName(INDEX);
        assertThat(index.isValid()).as("server %d", i).isTrue();
        for (int k = 0; k < RECORDS; k++)
          assertThat(index.get(new Object[] { "c" + k }).hasNext()).as("server %d, c%d", i, k).isTrue();
      }
      assertThat(new File(db.getDatabasePath()).list((dir, name) -> name.startsWith(lostFile + "."))).as("server %d", i).isEmpty();
    }
  }

  /** Closes the copy, empties the file of a bucket index as a power loss leaves it, and reopens the copy as the next request does. */
  private String loseTheFirstPageOn(final int serverIndex) throws Exception {
    final ArcadeDBServer server = getServer(serverIndex);
    final DatabaseInternal db = (DatabaseInternal) server.getDatabaseForOperator(getDatabaseName());
    final IndexInternal onBucket = ((TypeIndex) db.getSchema().getIndexByName(INDEX)).getIndexesOnBuckets()[0];
    final String fileName = onBucket.getMostRecentFileName();
    final String filePath = db.getFileManager().getFile(onBucket.getFileId()).getFilePath();
    db.getEmbedded().closeForReopen();
    server.removeDatabase(getDatabaseName());
    try (final RandomAccessFile raf = new RandomAccessFile(filePath, "rw")) {
      raf.setLength(0);
    }
    server.getDatabaseForOperator(getDatabaseName());
    return fileName;
  }
}
