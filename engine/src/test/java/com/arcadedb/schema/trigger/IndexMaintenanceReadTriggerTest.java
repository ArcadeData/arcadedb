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
package com.arcadedb.schema.trigger;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.fulltext.LSMTreeFullTextIndex;
import com.arcadedb.index.vector.LSMVectorIndex;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An index that rebuilds itself or recounts its corpus reads the records of its type for itself: the READ triggers of the type do
 * not run for such a read, while a read of a user still runs them. The read listeners of the Java API are called for both.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class IndexMaintenanceReadTriggerTest extends TestHelper {
  private static final int RECORDS = 50;

  /** How many times a READ trigger ran; static because the trigger is instantiated by class name. */
  static final AtomicInteger RAN = new AtomicInteger();

  public static class CountingTrigger implements JavaTrigger {
    @Override
    public boolean execute(final Database database, final Record record, final Record oldRecord) {
      RAN.incrementAndGet();
      return true;
    }

    @Override
    public boolean executeBeforeRead(final Database database, final RID rid) {
      RAN.incrementAndGet();
      return true;
    }
  }

  @Test
  void aVectorGraphBuildRunsNoReadTrigger() {
    createVectors();
    createTriggers("Item");
    final AtomicInteger listened = listen();

    buildVectorGraph();

    assertThat(RAN.get()).isZero();
    assertThat(listened.get()).as("the scan still reaches the records").isGreaterThanOrEqualTo(RECORDS);
    assertAUserReadRunsTheTriggers("Item");
  }

  @Test
  void aVectorGraphBuiltOnAnotherThreadRunsNoReadTrigger() throws Exception {
    createVectors();
    createTriggers("Item");
    final AtomicInteger listened = listen();

    final AtomicInteger failures = new AtomicInteger();
    final Thread builder = new Thread(this::buildVectorGraph);
    builder.setUncaughtExceptionHandler((thread, error) -> failures.incrementAndGet());
    builder.start();
    builder.join();

    assertThat(failures.get()).isZero();
    assertThat(RAN.get()).isZero();
    assertThat(listened.get()).isGreaterThanOrEqualTo(RECORDS);
  }

  @Test
  void aRecountOfTheFullTextCorpusRunsNoReadTrigger() {
    database.command("sql", "CREATE DOCUMENT TYPE Article").close();
    database.command("sql", "CREATE PROPERTY Article.text STRING").close();
    database.command("sql", "CREATE INDEX ON Article (text) FULL_TEXT METADATA {\"similarity\": \"BM25\"}").close();
    database.transaction(() -> {
      for (int i = 0; i < RECORDS; i++)
        database.newDocument("Article").set("text", "word" + i + " common").save();
    });
    createTriggers("Article");
    final AtomicInteger listened = listen();

    int recounted = 0;
    for (final TypeIndex index : database.getSchema().getType("Article").getAllIndexes(false))
      for (final IndexInternal bucketIndex : index.getIndexesOnBuckets())
        if (recounted == 0 && bucketIndex instanceof LSMTreeFullTextIndex fullText) {
          fullText.recomputeBM25Counters();
          recounted++;
        }

    assertThat(recounted).isEqualTo(1);
    assertThat(RAN.get()).isZero();
    assertThat(listened.get()).isGreaterThanOrEqualTo(RECORDS);
    assertAUserReadRunsTheTriggers("Article");
  }

  private void createVectors() {
    database.command("sql", "CREATE DOCUMENT TYPE Item").close();
    database.command("sql", "CREATE PROPERTY Item.embedding ARRAY_OF_FLOATS").close();
    database.command("sql", "CREATE INDEX ON Item (embedding) LSM_VECTOR METADATA {\"dimensions\": 4, \"similarity\": \"EUCLIDEAN\"}")
        .close();
    database.transaction(() -> {
      for (int i = 0; i < RECORDS; i++)
        database.newDocument("Item").set("embedding", new float[] { i, 1, i % 7, 2 }).save();
    });
    // The vectors written by a session are kept in memory: a build reads them from the records after a restart
    reopenDatabase();
  }

  private void buildVectorGraph() {
    for (final TypeIndex index : database.getSchema().getType("Item").getAllIndexes(false))
      for (final IndexInternal bucketIndex : index.getIndexesOnBuckets())
        if (bucketIndex instanceof LSMVectorIndex vector)
          vector.buildVectorGraphNow();
  }

  private void createTriggers(final String type) {
    for (final String timing : new String[] { "BEFORE", "AFTER" })
      database.command("sql", "CREATE TRIGGER " + timing.toLowerCase() + "Read " + timing + " READ ON TYPE " + type + " EXECUTE JAVA '"
          + CountingTrigger.class.getName() + "'").close();
    RAN.set(0);
  }

  private AtomicInteger listen() {
    final AtomicInteger listened = new AtomicInteger();
    database.getEvents().registerListener((AfterRecordReadListener) record -> {
      listened.incrementAndGet();
      return record;
    });
    return listened;
  }

  private void assertAUserReadRunsTheTriggers(final String type) {
    database.transaction(() -> {
      try (final ResultSet rows = database.query("sql", "SELECT FROM " + type)) {
        rows.stream().forEach(row -> row.getPropertyNames());
      }
    });
    assertThat(RAN.get()).isGreaterThanOrEqualTo(RECORDS);
  }
}
