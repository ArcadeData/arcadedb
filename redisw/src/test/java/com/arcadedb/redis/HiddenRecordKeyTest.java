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
package com.arcadedb.redis;

import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.Bucket;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.TypeAccessPolicy;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A key whose record a read rule hides answers as a key that is not there on every Redis read and delete by key, and a key of an
 * index over a property a rule may hide is refused, so neither the hit nor the miss tells the user anything about a hidden value.
 */
class HiddenRecordKeyTest {
  private static final String PATH = "target/databases/HiddenRecordKeyTest";

  private DatabaseFactory  factory;
  private DatabaseInternal database;

  @BeforeEach
  void setUp() {
    // without a security manager the engine asks no file permission at all, whatever user is bound
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = (DatabaseInternal) factory.create();

    database.command("sql", "CREATE DOCUMENT TYPE Post");
    database.command("sql", "CREATE PROPERTY Post.id INTEGER");
    database.command("sql", "CREATE PROPERTY Post.secret BOOLEAN");
    database.command("sql", "CREATE PROPERTY Post.ssn STRING");
    database.command("sql", "CREATE INDEX ON Post (id) UNIQUE");
    database.command("sql", "CREATE INDEX ON Post (ssn) UNIQUE");
    database.transaction(() -> {
      database.newDocument("Post").set("id", 1).set("secret", false).set("ssn", "a").save();
      database.newDocument("Post").set("id", 2).set("secret", true).set("ssn", "b").save();
    });
  }

  @AfterEach
  void tearDown() {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
    database.drop();
    factory.close();
  }

  @Test
  void aHiddenRecordIsAKeyThatIsNotThere() {
    restrict("{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"secret\",\"operator\":\"=\",\"value\":true}}");

    assertThat(RedisIndexKeys.lookup(database, "Post[id]", "1")).isNotNull();
    assertThat(RedisIndexKeys.lookup(database, "Post[id]", "2")).isNull();
    assertThat(answer("HGET Post[id] 1")).hasSize(1);
    assertThat(answer("HEXISTS Post[id] 1")).isNotEqualTo(answer("HEXISTS Post[id] 100"));
    // the answer a key that is not there gets, whatever the command
    for (final String command : new String[] { "HGET", "HEXISTS", "HMGET" })
      assertThat(answer(command + " Post[id] 2")).as(command).isEqualTo(answer(command + " Post[id] 100"));

    // the same answer a missing key gets, and nothing is deleted behind it
    assertThat(deleteByKey("Post[id]", "2")).isFalse();
    assertThat(deleteByKey("Post[id]", "100")).isFalse();
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
    assertThat(database.countType("Post", false)).isEqualTo(2L);
  }

  @Test
  void aHiddenRecordIsAKeyThatIsNotThereInTheIndexOfOneBucket() {
    final String bucketIndex = database.getSchema().getType("Post").getPolymorphicBucketIndexByBucketId(
        database.getSchema().getType("Post").getBuckets(false).getFirst().getFileId(), List.of("id")).getFirst().getName();
    restrict("{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"secret\",\"operator\":\"=\",\"value\":true}}");

    // the record with id 2 is in the one bucket of the type
    assertThat(RedisIndexKeys.lookup(database, bucketIndex, "1")).isNotNull();
    assertThat(RedisIndexKeys.lookup(database, bucketIndex, "2")).isNull();
  }

  @Test
  void anIndexOverAPropertyARuleMayHideIsRefused() {
    restrict("{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"ssn\"]}");

    for (final String key : new String[] { "a", "zzz" })
      assertThat(catchThrowable(() -> RedisIndexKeys.lookup(database, "Post[ssn]", key))).as("lookup of " + key)
          .isInstanceOf(SecurityException.class);
    assertThat(catchThrowable(() -> deleteByKey("Post[ssn]", "a"))).isInstanceOf(SecurityException.class);

    // an index over a property no rule touches is still answered
    assertThat(RedisIndexKeys.lookup(database, "Post[id]", "1")).isNotNull();
  }

  private boolean deleteByKey(final String indexName, final String key) {
    final boolean[] removed = new boolean[1];
    database.transaction(() -> removed[0] = RedisRecords.deleteByKey(database, indexName, key));
    return removed[0];
  }

  /** The rows the query-language command answers, as JSON. */
  private List<String> answer(final String command) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("redis", command)) {
      while (rs.hasNext())
        rows.add(rs.next().toJSON().toString());
    }
    return rows;
  }

  /** Binds a user who may read and write the type, narrowed by {@code privilege}. */
  private void restrict(final String privilege) {
    final TypeAccessPolicy policy = TypeAccessPolicy.of(true, List.of(new JSONObject(privilege)));
    final Map<Integer, TypeAccessPolicy> policies = new HashMap<>();
    for (final Bucket bucket : database.getSchema().getType("Post").getBuckets(true))
      policies.put(bucket.getFileId(), policy);

    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(new SecurityDatabaseUser() {
      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return true;
      }

      @Override
      public TypeAccessPolicy getAccessPolicy(final int fileId) {
        return policies.get(fileId);
      }

      @Override
      public boolean hasRecordReadPolicies() {
        return true;
      }

      @Override
      public String getName() {
        return "restricted";
      }

      @Override
      public long getResultSetLimit() {
        return -1L;
      }

      @Override
      public long getReadTimeout() {
        return -1L;
      }
    });
  }
}
