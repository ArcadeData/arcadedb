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
package com.arcadedb.function.sql.vector;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.Bucket;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.index.sparsevector.SparseVectorScoringPool;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code vector.sparseNeighbors} over a type with several buckets searches them on pool threads: what those threads do against
 * the database is done as the user who issued the query, as on the calling thread of a single bucket search.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SparseNeighborsCallerUserTest {
  private static final String PATH        = "target/databases/SparseNeighborsCallerUserTest";
  private static final String USER_NAME   = "reader";
  private static final String NO_USER     = "<none>";
  private static final String SEVERAL     = "Product";
  private static final String SINGLE      = "Book";
  private static final String OTHER       = "Category";
  private static final String POOL_THREAD = "ArcadeDB-SparseVectorScorer-";

  /** The users and the threads of the record reads seen since the last {@link #forgetReads()}. */
  private final Set<String> readingUsers   = ConcurrentHashMap.newKeySet();
  private final Set<String> readingThreads = ConcurrentHashMap.newKeySet();

  private DatabaseFactory factory;
  private Database        database;

  @BeforeEach
  void setUp() {
    // A security manager, or the database checks no permission at all
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();

    database.command("sql", "CREATE DOCUMENT TYPE " + OTHER);
    database.transaction(() -> database.newDocument(OTHER).set("name", "books").save());
    createSearchedType(SEVERAL, 4);
    createSearchedType(SINGLE, 1);

    database.getEvents().registerListener((AfterRecordReadListener) record -> {
      final String user = database.getCurrentUserName();
      readingUsers.add(user != null ? user : NO_USER);
      readingThreads.add(Thread.currentThread().getName());
      return record;
    });
  }

  @AfterEach
  void tearDown() {
    bindUser(null);
    database.drop();
    factory.close();
  }

  /** The per-bucket searches and the document frequency counts of an IDF search are both handed to the pool through here. */
  @Test
  void theTasksOfAFanOutRunAsTheCaller() {
    bindUser(userWithoutReadOn(null));
    final List<Callable<String>> tasks = new ArrayList<>();
    for (int i = 0; i < 8; i++)
      tasks.add(() -> Thread.currentThread().getName().startsWith(POOL_THREAD) + " " + database.getCurrentUserName());

    assertThat(SparseVectorScoringPool.runAll((DatabaseInternal) database, tasks, false)).containsOnly("true " + USER_NAME);
  }

  @Test
  void theRecordsASearchScoresAreReadAsTheCaller() {
    assertReadAsTheCaller("{}");
  }

  @Test
  void theCandidatesAConditionIsTestedOnAreReadAsTheCaller() {
    assertReadAsTheCaller("{'where': 'tokens IS NOT NULL'}");
  }

  @Test
  void theSubQueriesOfAConditionRunAsTheCaller() {
    assertReadAsTheCaller("{'where': '(SELECT FROM " + OTHER + ").size() > 0'}");
  }

  @Test
  void theGroupKeysOfAGroupedSearchAreReadAsTheCaller() {
    assertReadAsTheCaller("{'groupBy': 'category'}");
  }

  @Test
  void aSearchOverSeveralBucketsChecksPermissionsAsASearchOverOne() {
    bindUser(userWithoutReadOn(OTHER));
    final String options = "{'where': '(SELECT FROM " + OTHER + ").size() > 0'}";

    for (final String typeName : List.of(SINGLE, SEVERAL))
      assertThatThrownBy(() -> search(typeName, options)).as(typeName).isInstanceOf(SecurityException.class)
          .hasMessageContaining("is not allowed to");
  }

  /** The pool threads serve every query: none of them may keep the user of the one it served last. */
  @Test
  void aPoolThreadDoesNotKeepTheUserOfItsPreviousSearch() {
    bindUser(userWithoutReadOn(null));
    for (int i = 0; i < 20; i++)
      search(SEVERAL, "{}");

    bindUser(null);
    forgetReads();
    for (int i = 0; i < 20; i++)
      search(SEVERAL, "{}");

    assertThat(readingUsers).containsExactly(NO_USER);
  }

  private void assertReadAsTheCaller(final String options) {
    bindUser(userWithoutReadOn(null));
    forgetReads();

    assertThat(search(SEVERAL, options)).isGreaterThan(0);

    assertThat(readingThreads).as("the search over several buckets runs on the pool")
        .anyMatch(name -> name.startsWith(POOL_THREAD));
    assertThat(readingUsers).containsExactly(USER_NAME);
  }

  private void forgetReads() {
    readingUsers.clear();
    readingThreads.clear();
  }

  private void createSearchedType(final String typeName, final int buckets) {
    database.command("sql", "CREATE DOCUMENT TYPE " + typeName + " BUCKETS " + buckets);
    database.command("sql", "CREATE PROPERTY " + typeName + ".tokens ARRAY_OF_INTEGERS");
    database.command("sql", "CREATE PROPERTY " + typeName + ".weights ARRAY_OF_FLOATS");
    database.command("sql", "CREATE PROPERTY " + typeName + ".category STRING");
    database.command("sql", "CREATE INDEX ON " + typeName + " (tokens, weights) LSM_SPARSE_VECTOR METADATA { dimensions: 10 }");
    database.transaction(() -> {
      for (int i = 0; i < 16; i++)
        database.newDocument(typeName).set("tokens", new int[] { 1, 2 }).set("weights", new float[] { 1.0f - i * 0.01f, 0.5f })
            .set("category", "c" + i % 3).save();
    });
  }

  /** Returns how many neighbors the search answered. */
  private int search(final String typeName, final String options) {
    try (final ResultSet rs = database.query("sql",
        "SELECT `vector.sparseNeighbors`('" + typeName + "[tokens,weights]', [1], [1.0], 3, " + options + ") AS hits")) {
      return rs.next().<List<?>>getProperty("hits").size();
    }
  }

  private void bindUser(final SecurityDatabaseUser user) {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(user);
  }

  /** May do everything, except reading the records of {@code excludedType} when one is given. */
  private SecurityDatabaseUser userWithoutReadOn(final String excludedType) {
    final Set<Integer> excludedFiles = new HashSet<>();
    if (excludedType != null)
      for (final Bucket bucket : database.getSchema().getType(excludedType).getBuckets(true))
        excludedFiles.add(bucket.getFileId());

    return new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return USER_NAME;
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return !excludedFiles.contains(fileId);
      }

      @Override
      public boolean requestAccessOnType(final String typeName, final ACCESS access) {
        return !typeName.equals(excludedType);
      }

      @Override
      public long getResultSetLimit() {
        return -1L;
      }

      @Override
      public long getReadTimeout() {
        return -1L;
      }
    };
  }
}
