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
package com.arcadedb.index;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DeferredReadEvents;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.TypeIndexBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #16337: an index on a property nothing declares keys an integer past 2^53 by its digits and the FLOAT holding the same number by
 * its shortest decimal, so a UNIQUE index let both in, although both languages call them equal.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class UniqueLargeNumberTest extends TestHelper {
  private static final long TWO_60      = 1L << 60;
  /** Another number, whose digits are the text the FLOAT 2^60 is keyed under. */
  private static final long TWO_60_TEXT = 1152921504606847000L;

  @Test
  void theStatementsOfTheReport() {
    database.command("opencypher", "CREATE CONSTRAINT FOR (n:U) REQUIRE n.k IS UNIQUE").close();
    cypher("CREATE (:U {k: 1152921504606846976})");
    assertThatThrownBy(() -> cypher("CREATE (:U {k: 1152921504606846976.0})")).hasStackTraceContaining("DuplicatedKeyException");
    assertThat(database.countType("U", true)).isEqualTo(1);
  }

  @ParameterizedTest
  @EnumSource(value = Schema.INDEX_TYPE.class, names = { "LSM_TREE", "HASH" })
  void anEqualNumberIsRefusedWhateverItIsWrittenWith(final Schema.INDEX_TYPE indexType) {
    createType(2);
    createIndex(indexType, "k");
    for (final long number : new long[] { TWO_60, Long.MIN_VALUE, -TWO_60, 1L << 62 }) {
      insert(number);
      refused(() -> insert((double) number));
      database.transaction(() -> database.command("sql", "DELETE FROM U").close());
      insert((double) number);
      refused(() -> insert(number));
    }
  }

  @Test
  void differentValuesAreAccepted() {
    createType(1);
    createIndex(Schema.INDEX_TYPE.LSM_TREE, "k");
    insert(TWO_60);
    // the text of the FLOAT 2^60, but not that number
    insert(TWO_60_TEXT);
    insert(TWO_60 + 1);
    insert((double) (TWO_60 + 256));
    // strings are no numbers
    insert(String.valueOf(1L << 61));
    insert(Double.valueOf(1L << 61));
    assertThat(database.countType("U", true)).isEqualTo(6);
  }

  @ParameterizedTest
  @EnumSource(value = Schema.INDEX_TYPE.class, names = { "LSM_TREE", "HASH" })
  void twoEqualNumbersInOneTransaction(final Schema.INDEX_TYPE indexType) {
    createType(2);
    createIndex(indexType, "k");
    refused(() -> database.transaction(() -> {
      save(TWO_60);
      save((double) TWO_60);
    }));
    assertThat(database.countType("U", true)).isZero();
  }

  @Test
  void aNumberTheTransactionFreesCanBeTaken() {
    createType(2);
    createIndex(Schema.INDEX_TYPE.LSM_TREE, "k");
    insert(TWO_60);
    database.transaction(() -> {
      database.command("sql", "DELETE FROM U").close();
      save((double) TWO_60);
    });
    database.transaction(() -> {
      database.command("sql", "UPDATE U SET k = 1").close();
      save(TWO_60);
    });
    // a record that changes only the class of its own number
    database.transaction(() -> database.command("sql", "UPDATE U SET k = :v WHERE k = :v", Map.of("v", (double) TWO_60)).close());
    assertThat(database.countType("U", true)).isEqualTo(2);
    refused(() -> insert(TWO_60));
  }

  @Test
  void aCompositeKeyComparesEveryNumber() {
    createType(1);
    createIndex(Schema.INDEX_TYPE.LSM_TREE, "k", "g");
    database.transaction(() -> database.newDocument("U").set("k", TWO_60).set("g", Long.MIN_VALUE).save());
    database.transaction(() -> database.newDocument("U").set("k", (double) TWO_60).set("g", 1).save());
    refused(() -> database.transaction(() -> database.newDocument("U").set("k", (double) TWO_60).set("g", (double) Long.MIN_VALUE).save()));
    refused(() -> database.transaction(() -> database.newDocument("U").set("k", (double) TWO_60).set("g", Long.MIN_VALUE).save()));
  }

  @Test
  void theItemsOfAListAreCheckedToo() {
    createType(1);
    database.getSchema().getType("U").createProperty("k", Type.LIST);
    createIndex(Schema.INDEX_TYPE.LSM_TREE, "k by item");
    database.transaction(() -> database.newDocument("U").set("k", List.of(5L, TWO_60, (double) TWO_60)).save());
    refused(() -> database.transaction(() -> database.newDocument("U").set("k", List.of((double) TWO_60)).save()));
  }

  /** The check of each batch, the sorted build, and the check left to the end of a build. */
  @ParameterizedTest
  @ValueSource(longs = { 0, 1 })
  void aBuildRefusesThem(final long sortedFrom) {
    database.getConfiguration().setValue(GlobalConfiguration.INDEX_BUILD_SORTED_UNIQUE_MIN_RECORDS, sortedFrom);
    createType(2);
    insert(TWO_60);
    insert(TWO_60_TEXT);
    for (int i = 0; i < 10; i++)
      insert(i);
    createIndex(Schema.INDEX_TYPE.LSM_TREE, "k");
    database.getSchema().dropIndex("U[k]");
    insert((double) TWO_60 * 2);
    insert(TWO_60 * 2);
    refused(() -> createIndex(Schema.INDEX_TYPE.LSM_TREE, "k"));
    assertThat(database.getSchema().getType("U").getAllIndexes(false)).isEmpty();
  }

  @ParameterizedTest
  @EnumSource(value = Schema.INDEX_TYPE.class, names = { "LSM_TREE", "HASH" })
  void aRebuildOfAValidIndexIsAccepted(final Schema.INDEX_TYPE indexType) {
    createType(1);
    createIndex(indexType, "k");
    insert(TWO_60);
    insert(TWO_60_TEXT);
    insert(3);
    database.command("sql", "REBUILD INDEX `U[k]`").close();
    refused(() -> insert((double) TWO_60));
  }

  /** Two equal numbers a version before let in: every form of the rebuild reports them, of an index of one bucket too. */
  @ParameterizedTest
  @ValueSource(strings = { "REBUILD INDEX `U[k]`", "REBUILD INDEX *" })
  void aRebuildReportsTheEqualNumbersAnEarlierVersionLetIn(final String rebuild) {
    createType(1);
    createIndex(Schema.INDEX_TYPE.LSM_TREE, "k");
    insert(TWO_60);
    // the record alone, with no check of the other text, as that version made: the rebuild writes its entry
    addWithNoCheck((double) TWO_60);
    if (rebuild.endsWith("*"))
      // the sweep goes on and reports what failed
      try (final ResultSet rs = database.command("sql", rebuild)) {
        assertThat(rs.next().<List<String>>getProperty("failedIndexes")).containsExactly("U[k]");
      }
    else
      refused(() -> database.command("sql", rebuild).close());
  }

  /** The entry of a record that moved to another key since the index was read is no duplicate. */
  @Test
  void aHolderIsComparedOnEveryColumnOfItsKey() {
    createType(1);
    database.getSchema().getType("U").createProperty("s", Type.STRING);
    database.getSchema().getType("U").createProperty("d", Type.LONG);
    createIndex(Schema.INDEX_TYPE.LSM_TREE, "k", "s", "d");
    final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("U[k,s,d]");
    final RID[] rids = new RID[3];
    database.transaction(() -> {
      rids[0] = database.newDocument("U").set("k", TWO_60).set("s", "a").set("d", 1L).save().getIdentity();
      rids[1] = database.newDocument("U").set("k", (double) TWO_60).set("s", "z").set("d", 1L).save().getIdentity();
      rids[2] = database.newDocument("U").set("k", (double) TWO_60).set("s", "a").set("d", 2L).save().getIdentity();
    });
    final String exact = String.valueOf(TWO_60);
    final String shortest = String.valueOf(TWO_60_TEXT);
    for (int i = 1; i < 3; i++)
      assertThat(index.holdEqualNumbers(rids[0], new Object[] { exact, "a", 1L }, rids[i], new Object[] { shortest, "a", 1L })).isFalse();
    assertThat(index.holdEqualNumbers(rids[0], new Object[] { exact, "a", 1L }, rids[2], new Object[] { shortest, "a", 2 })).isFalse();
    refused(() -> database.transaction(() -> database.newDocument("U").set("k", (double) TWO_60).set("s", "a").set("d", 1L).save()));
  }

  /** The index holds what is stored, whatever a listener answers in its place. */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aHolderAListenerRewritesIsStillTheHolder(final boolean toANumberOfTheSameText) {
    createType(1);
    createIndex(Schema.INDEX_TYPE.LSM_TREE, "k");
    insert((double) TWO_60);
    final Object rewritten = toANumberOfTheSameText ? (Object) TWO_60_TEXT : "hidden";
    final AfterRecordReadListener listener = record -> record.asDocument().modify().set("k", rewritten);
    database.getSchema().getType("U").getEvents().registerListener(listener);
    try {
      refused(() -> insert(TWO_60));
      insert(3);
    } finally {
      database.getSchema().getType("U").getEvents().unregisterListener(listener);
    }
    assertThat(database.countType("U", true)).isEqualTo(2);
  }

  /** The other way round: a string stays a string for the index when a listener answers a number in its place. */
  @Test
  void aStringAListenerRewritesToANumberIsNoHolder() {
    createType(1);
    createIndex(Schema.INDEX_TYPE.LSM_TREE, "k");
    insert(String.valueOf(TWO_60_TEXT));
    final AfterRecordReadListener listener = record -> record.asDocument().modify().set("k", (double) TWO_60);
    database.getSchema().getType("U").getEvents().registerListener(listener);
    try {
      // the transaction holds the record as the listener rewrote it
      database.transaction(() -> {
        database.iterateType("U", true).forEachRemaining(Record::getIdentity);
        save(TWO_60);
      });
      database.command("sql", "REBUILD INDEX `U[k]`").close();
    } finally {
      database.getSchema().getType("U").getEvents().unregisterListener(listener);
    }
    assertThat(database.countType("U", true)).isEqualTo(2);
  }

  /** A listener that waits for the commit of another thread is not run while the check of a rebuild holds the commits off. */
  @Test
  @Timeout(120)
  void aListenerThatWaitsForACommitDoesNotStopTheCheck() {
    createType(1);
    database.getSchema().createDocumentType("Other");
    // not unique: the two numbers are in, as an earlier version let them in a unique one
    final TypeIndexBuilder builder = database.getSchema().buildTypeIndex("U", new String[] { "k" });
    builder.withDefaultKeyTypesForUndeclaredProperties(new Type[] { Type.STRING });
    builder.withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(false).create();
    final RID[] rids = new RID[2];
    database.transaction(() -> {
      rids[0] = database.newDocument("U").set("k", TWO_60).save().getIdentity();
      rids[1] = database.newDocument("U").set("k", (double) TWO_60).save().getIdentity();
    });
    final AfterRecordReadListener listener = record -> {
      final Thread writer = new Thread(() -> database.transaction(() -> database.newDocument("Other").save()));
      writer.start();
      try {
        writer.join();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      return record;
    };
    database.getSchema().getType("U").getEvents().registerListener(listener);
    try {
      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("U[k]");
      assertThat(index.findHolderOfEqualNumber(rids[0], new Object[] { String.valueOf(TWO_60) })).isEqualTo(rids[1]);
    } finally {
      database.getSchema().getType("U").getEvents().unregisterListener(listener);
    }
  }

  /** A record as a version before let it in, whose value nothing checks. */
  private void addWithNoCheck(final Object value) {
    database.transaction(() -> {
      final LocalBucket bucket = (LocalBucket) database.getSchema().getType("U").getBuckets(false).getFirst();
      bucket.createRecord(database.newDocument("U").set("k", value), false);
      ((DatabaseInternal) database).getTransaction().updateBucketRecordDelta(bucket.getFileId(), +1);
    });
  }

  /** Each record held the number at some moment, never both in one committed state: no duplicate, whatever is read between two commits. */
  @ParameterizedTest
  @EnumSource(Database.TRANSACTION_ISOLATION_LEVEL.class)
  void valuesOfDifferentCommitsAreNoDuplicate(final Database.TRANSACTION_ISOLATION_LEVEL isolation) {
    createType(1);
    createIndex(Schema.INDEX_TYPE.LSM_TREE, "k");
    final RID[] rids = new RID[2];
    database.transaction(() -> {
      rids[0] = database.newDocument("U").set("k", TWO_60).save().getIdentity();
      rids[1] = database.newDocument("U").set("k", TWO_60_TEXT).save().getIdentity();
    });
    final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("U[k]");
    final Thread reader = Thread.currentThread();
    final AtomicInteger commits = new AtomicInteger();
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    // the observer is told of the records whose read events are kept back, so there has to be a listener
    final AfterRecordReadListener listener = record -> record;
    database.getEvents().registerListener(listener);
    // the first record is loaded, then the second one
    DeferredReadEvents.setRecordLoadedObserver(() -> {
      if (Thread.currentThread() == reader) {
        if (commits.get() == 0)
          commitElsewhere(rids, 7, (double) TWO_60, commits, failure);
        else if (commits.get() == 1)
          commitElsewhere(rids, TWO_60, TWO_60_TEXT, commits, failure);
      }
    });
    database.begin(isolation);
    try {
      assertThat(index.findHolderOfEqualNumber(rids[0], new Object[] { String.valueOf(TWO_60) })).isNull();
    } finally {
      database.rollback();
      DeferredReadEvents.setRecordLoadedObserver(null);
      database.getEvents().unregisterListener(listener);
    }
    assertThat(failure.get()).isNull();
    assertThat(commits.get()).isEqualTo(2);
  }

  private void commitElsewhere(final RID[] rids, final Object first, final Object second, final AtomicInteger commits,
      final AtomicReference<Throwable> failure) {
    final Thread writer = new Thread(() -> {
      try {
        database.transaction(() -> {
          rids[0].asDocument(true).modify().set("k", first).save();
          rids[1].asDocument(true).modify().set("k", second).save();
        });
      } catch (final Throwable e) {
        failure.set(e);
      }
    });
    writer.start();
    try {
      writer.join();
    } catch (final InterruptedException e) {
      failure.set(e);
    }
    commits.incrementAndGet();
  }

  @Test
  void theTextUnderWhichAnEqualNumberIsKept() {
    assertThat(EqualNumberKeys.equalTextOf("1152921504606846976")).isEqualTo("1152921504606847000");
    assertThat(EqualNumberKeys.equalTextOf("1152921504606847000")).isEqualTo("1152921504606846976");
    assertThat(EqualNumberKeys.equalTextOf("-9223372036854775808")).isEqualTo("-9223372036854776000");
    for (final String text : new String[] { "1152921504606846977", "1000000000000000000", "9007199254740994", "123", "1234567890123456",
        "115292150460684697a", "1152921504606846976.5", "" })
      assertThat(EqualNumberKeys.equalTextOf(text)).as(text).isNull();
  }

  private void createType(final int buckets) {
    database.getSchema().buildDocumentType().withName("U").withTotalBuckets(buckets).create();
  }

  private void createIndex(final Schema.INDEX_TYPE indexType, final String... properties) {
    final TypeIndexBuilder builder = database.getSchema().buildTypeIndex("U", properties);
    final Type[] keyTypes = new Type[properties.length];
    Arrays.fill(keyTypes, Type.STRING);
    builder.withDefaultKeyTypesForUndeclaredProperties(keyTypes);
    builder.withType(indexType).withUnique(true).create();
  }

  private void insert(final Object value) {
    database.transaction(() -> save(value));
  }

  private void save(final Object value) {
    database.newDocument("U").set("k", value).save();
  }

  private void cypher(final String command) {
    database.transaction(() -> database.command("opencypher", command).close());
  }

  private static void refused(final Runnable write) {
    assertThatThrownBy(write::run).isInstanceOfAny(DuplicatedKeyException.class, IndexException.class).hasStackTraceContaining(
        "DuplicatedKeyException");
  }
}
