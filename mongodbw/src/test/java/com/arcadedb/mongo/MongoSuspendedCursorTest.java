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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.ResultSet;
import com.mongodb.MongoClient;
import com.mongodb.MongoClientOptions;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoCredential;
import com.mongodb.ServerAddress;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.awaitility.Awaitility.await;

/**
 * The cursor of a sorted {@code find} keeps its rows between two batches while there is room in the heap budget the queries share
 * ({@link GlobalConfiguration#QUERY_MAX_HEAP_RAM}), and gives them up to a query that runs when there is none.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class MongoSuspendedCursorTest extends BaseMongoServerTest {
  private static final long   MB         = 1024 * 1024;
  private static final int    BUDGET_MB  = 14;
  private static final int    ROWS       = 40;
  private static final String COLLECTION = "WaitingDocument";

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("MongoDB:com.arcadedb.mongo.MongoDBProtocolPlugin");
  }

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    super.endTest();
  }

  @Test
  void waitingCursorsGiveTheirRowsUpToTheQueriesThatRun() {
    getDatabase(0);
    try (final MongoClient client = new MongoClient(new ServerAddress("localhost", getServerMongoPort()),
        MongoCredential.createPlainCredential("root", getDatabaseName(), DEFAULT_PASSWORD_FOR_TESTS.toCharArray()),
        MongoClientOptions.builder().serverSelectionTimeout(5000).build())) {
      final MongoDatabase db = client.getDatabase(getDatabaseName());
      db.createCollection(COLLECTION);
      final List<Document> documents = new ArrayList<>();
      for (int i = 0; i < ROWS; i++)
        documents.add(new Document("_id", i).append("payload", String.format("%03d", i) + "x".repeat(100_000)));
      db.getCollection(COLLECTION).insertMany(documents);

      final long baseline = QueryHeapBudget.getReservedBytes();
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(baseline / MB + BUDGET_MB);

      final List<Long> open = new ArrayList<>();
      for (int i = 0; i < 3; i++)
        open.add(openCursor(db));
      assertThat(QueryHeapBudget.getReservedBytes()).isGreaterThan(baseline + 8 * MB);

      assertThat(sortElsewhere()).isEqualTo(ROWS);

      // Only the one that waited for the longest had to go, and is answered as a cursor mongod closed
      final MongoCommandException refused = catchThrowableOfType(MongoCommandException.class, () -> getMore(db, open.get(0), 1));
      assertThat(refused.getErrorCode()).isEqualTo(43);
      assertThat(getMore(db, open.get(2), 100)).isEqualTo(ROWS - 1);
      assertThat(getMore(db, open.get(1), 1)).isEqualTo(1);

      // Any number of them: the ones before make room
      for (int i = 0; i < 10; i++)
        open.add(openCursor(db));
      assertThat(getMore(db, open.getLast(), 100)).isEqualTo(ROWS - 1);
      db.runCommand(new Document("killCursors", COLLECTION).append("cursors", open));
      await().atMost(Duration.ofSeconds(20)).until(() -> QueryHeapBudget.getReservedBytes() == baseline);
    }
  }

  private static long openCursor(final MongoDatabase db) {
    final Document reply = db.runCommand(
        new Document("find", COLLECTION).append("sort", new Document("payload", 1)).append("batchSize", 1));
    final long id = ((Number) ((Document) reply.get("cursor")).get("id")).longValue();
    assertThat(id).isNotZero();
    return id;
  }

  private static int getMore(final MongoDatabase db, final long id, final int batchSize) {
    final Document reply = db.runCommand(new Document("getMore", id).append("collection", COLLECTION).append("batchSize", batchSize));
    return ((List<?>) ((Document) reply.get("cursor")).get("nextBatch")).size();
  }

  private int sortElsewhere() {
    int rows = 0;
    try (final ResultSet result = getServerDatabase(0, getDatabaseName()).query("sql",
        "SELECT payload FROM " + COLLECTION + " ORDER BY payload")) {
      while (result.hasNext()) {
        result.next();
        ++rows;
      }
    }
    return rows;
  }
}
