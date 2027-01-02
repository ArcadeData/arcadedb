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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.query.opencypher.ast.CypherTypeName;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.RWLockContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Issue #15560: {@code CREATE CONSTRAINT ... IS TYPED}, {@code IS NOT NULL} and {@code IS NODE KEY} checked the stored records and then
 * changed the schema, with nothing between the two to keep a transaction from committing. Its record was checked by neither, and the
 * statement reported success over a record that violates the constraint.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherConstraintUnderConcurrentCommitTest extends TestHelper {
  private final ExecutorService otherThread = Executors.newSingleThreadExecutor();

  @AfterEach
  void stopTheOtherThread() {
    otherThread.shutdownNow();
  }

  /** The commit comes while the stored records are read: it waits for the statement, and is then refused. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
      // a new property
      "       | n.p IS :: INTEGER            | 5                           | '12'",
      "       | n.p IS :: FLOAT              | 5.5                         | 5",
      // a property declared with another type
      "STRING | n.p IS :: DURATION           | 'P1D'                       | 'not a duration'",
      "       | n.p IS :: VECTOR<FLOAT32>(2) | vector([1, 2], 2, FLOAT32)  | vector([1, 2, 3], 3, FLOAT32)",
      "       | n.p IS NOT NULL              | 5                           | null",
      "       | n.p IS NODE KEY              |                             | null" })
  void aCommitDuringTheCheck(final String declaredAs, final String requirement, final String conforming, final String violating)
      throws Exception {
    createType(declaredAs);
    storeInEveryBucket(conforming);
    final boolean isKey = requirement.contains("KEY");
    beginOnTheOtherThread("CREATE (:T {p: " + violating + "})");

    final Commit commit = new Commit();
    final AfterRecordReadListener duringTheCheck = record -> {
      // a KEY reads the records before it builds its index too: the check under test is the one after the build
      if (!isKey || !type().getAllIndexes(false).isEmpty() && isInTheSchemaSession())
        commit.startOnceReading(lastBucketId(), record.getIdentity());
      return record;
    };
    type().getEvents().registerListener(duringTheCheck);
    try {
      cypher("CREATE CONSTRAINT c FOR (n:T) REQUIRE " + requirement);
    } finally {
      type().getEvents().unregisterListener(duringTheCheck);
    }

    assertThat(commit.blocked).as("the commit waited for the statement").isTrue();
    assertThatThrownBy(() -> commit.result.get(60, TimeUnit.SECONDS)).hasCauseInstanceOf(ValidationException.class);
    assertThat(storedRecords()).isEqualTo(3);
    assertThat(constraints()).isEqualTo(1);
  }

  /** The values of a NODE KEY are read again once its index is built: what was committed meanwhile refuses it, and nothing of it stays. */
  @ParameterizedTest
  @CsvSource(quoteCharacter = '`', value = { "null, false", "4.5, true" })
  void aCommitWhileTheIndexOfANodeKeyIsBuilt(final String value, final boolean retryable) throws Exception {
    createType(null);
    storeInEveryBucket(null);
    beginOnTheOtherThread("CREATE (:T {p: " + value + "})");

    final Commit commit = new Commit();
    // the records are read for their existence first, and then for the type the index keys them as
    commit.readsBefore = retryable ? 1 : 0;
    final AfterRecordReadListener duringTheFirstCheck = record -> {
      commit.startOnceReading(lastBucketId(), record.getIdentity());
      return record;
    };
    type().getEvents().registerListener(duringTheFirstCheck);
    try {
      assertThatThrownBy(() -> cypher("CREATE CONSTRAINT c FOR (n:T) REQUIRE n.p IS NODE KEY")).satisfies(
          e -> assertThat(retryable ? CauseChain.find(e, NeedRetryException.class) : CauseChain.find(e, ValidationException.class))
              .isNotNull());
    } finally {
      type().getEvents().unregisterListener(duringTheFirstCheck);
    }

    assertThat(commit.blocked).isFalse();
    commit.result.get(60, TimeUnit.SECONDS);
    assertThat(storedRecords()).isEqualTo(4);
    assertNothingWasDeclared();
    if (retryable) {
      cypher("CREATE CONSTRAINT c FOR (n:T) REQUIRE n.p IS NODE KEY");
      assertThat(type().getProperty("p").getType()).isEqualTo(Type.STRING);
    }
  }

  /** The commit comes after the constraint: held to the rule the statement applied to the stored values, not to the declared type. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
      "n.p IS :: INTEGER            | '12'",
      "n.p IS :: FLOAT              | 5",
      "n.p IS :: FLOAT              | '5.5'",
      "n.p IS :: DURATION           | 86400",
      "n.p IS :: LOCAL TIME         | 12",
      "n.p IS :: ZONED DATETIME     | 12",
      "n.p IS :: LIST<INTEGER>      | [1, 'a']",
      "n.p IS :: VECTOR<FLOAT32>(2) | [1.5, 2.5]",
      "n.p IS :: VECTOR<FLOAT32>(2) | vector([1, 2, 3], 3, FLOAT32)",
      "n.p IS NOT NULL              | null",
      "n.p IS NODE KEY              | null" })
  void aCommitAfterTheConstraint(final String requirement, final String violating) throws Exception {
    createType(null);
    beginOnTheOtherThread("CREATE (:T {p: " + violating + "})");
    cypher("CREATE CONSTRAINT FOR (n:T) REQUIRE " + requirement);
    assertCommitIsRefused();
    assertThat(storedRecords()).isZero();
  }

  @Test
  void anUpdateCommittedAfterTheConstraint() throws Exception {
    createType(null);
    database.transaction(() -> cypher("CREATE (:T {p: 5.5})"));
    beginOnTheOtherThread("MATCH (n:T) SET n.p = 5");
    cypher("CREATE CONSTRAINT c FOR (n:T) REQUIRE n.p IS :: FLOAT");
    assertCommitIsRefused();
    assertThat(storedValuesOf("n.p IS :: FLOAT")).isEqualTo(1);
  }

  /** Inherited by a sub type, and checked there too. */
  @Test
  void aRecordOfASubTypeCommittedAfterTheConstraint() throws Exception {
    createType(null);
    database.command("sql", "CREATE VERTEX TYPE S EXTENDS T").close();
    beginOnTheOtherThread("CREATE (:S {p: 86400})");
    cypher("CREATE CONSTRAINT c FOR (n:T) REQUIRE n.p IS :: DURATION");
    assertCommitIsRefused();
  }

  /** A replica receives the constraint by reading the schema again: the type it requires comes with the declaration. */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void theConstraintComesWithAReloadOfTheSchema(final boolean incremental) throws Exception {
    createType(null);
    cypher("CREATE CONSTRAINT c FOR (n:T) REQUIRE n.p IS :: DURATION");
    final LocalSchema schema = database.getSchema().getEmbedded();
    final JSONObject withTheConstraint = new JSONObject(schema.toJSON().toString());
    cypher("DROP CONSTRAINT c");
    beginOnTheOtherThread("CREATE (:T {p: 86400})");

    schema.update(withTheConstraint);
    if (incremental)
      assertThat(schema.loadIncremental(ComponentFile.MODE.READ_WRITE, Set.of(), Set.of())).isTrue();
    else
      schema.load(ComponentFile.MODE.READ_WRITE, true);
    assertThat(constraints()).isEqualTo(1);
    assertCommitIsRefused();
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
      "n.p IS :: INTEGER            | 12",
      "n.p IS :: FLOAT              | 5.5",
      "n.p IS :: DURATION           | duration('P1D')",
      "n.p IS :: LOCAL DATETIME     | localdatetime('2026-01-01T10:00:00')",
      "n.p IS :: ZONED DATETIME     | datetime('2026-01-01T10:00:00+02:00')",
      "n.p IS :: DATE               | date('2026-01-01')",
      "n.p IS :: POINT              | point({x: 1, y: 2})",
      "n.p IS :: LIST<FLOAT>        | [1.5, 2.5]",
      "n.p IS :: VECTOR<FLOAT32>(2) | vector([1, 2], 2, FLOAT32)",
      "n.p IS NOT NULL              | 'a'",
      "n.p IS NODE KEY              | 'a'" })
  void whatConformsCommits(final String requirement, final String conforming) throws Exception {
    createType(null);
    onTheOtherThread(() -> {
      database.begin();
      cypher("CREATE (:T {p: " + conforming + ", other: 1})");
      return null;
    });
    cypher("CREATE CONSTRAINT FOR (n:T) REQUIRE " + requirement);
    onTheOtherThread(() -> {
      cypher("MATCH (n:T) SET n.other = 2");
      database.commit();
      return null;
    });
    assertThat(storedRecords()).isEqualTo(1);
    if (requirement.contains("::"))
      assertThat(storedValuesOf(requirement)).isEqualTo(1);
  }

  /** The constraint is dropped before the commit: nothing holds the value any more. */
  @Test
  void aConstraintDroppedBeforeTheCommitRefusesNothing() throws Exception {
    createType(null);
    beginOnTheOtherThread("CREATE (:T {p: 86400})");
    cypher("CREATE CONSTRAINT c FOR (n:T) REQUIRE n.p IS :: DURATION");
    cypher("DROP CONSTRAINT c");
    commitOnTheOtherThread();
    assertThat(storedRecords()).isEqualTo(1);
  }

  /** The second property cannot be declared, because a sub type declares it with another type: the first one does not stay. */
  @ParameterizedTest
  @ValueSource(strings = { "IS NOT NULL", "IS NODE KEY", "IS :: INTEGER" })
  void aDeclarationRefusedHalfWayIsTakenBack(final String requirement) {
    createType(null);
    database.command("sql", "CREATE VERTEX TYPE S EXTENDS T").close();
    database.command("sql", "CREATE PROPERTY S.q DATE").close();
    database.command("sql", "CREATE INDEX ON S (q) NOTUNIQUE").close();

    assertThatThrownBy(() -> cypher("CREATE CONSTRAINT c FOR (n:T) REQUIRE (n.p, n.q) " + requirement))
        .hasStackTraceContaining("'q'").satisfies(e -> assertThat(e.getSuppressed()).isEmpty());
    assertNothingWasDeclared();
  }

  /** Nothing to declare: the statement neither reads the records nor excludes the other transactions. */
  @ParameterizedTest
  @ValueSource(strings = { "n.p IS :: INTEGER", "n.p IS NOT NULL", "n.p IS NODE KEY" })
  void aConstraintAlreadyThereReadsNothing(final String requirement) {
    createType(null);
    storeInEveryBucket(null);
    cypher("CREATE CONSTRAINT c FOR (n:T) REQUIRE " + requirement);
    final int[] read = new int[1];
    final AfterRecordReadListener counter = record -> {
      read[0]++;
      return record;
    };
    type().getEvents().registerListener(counter);
    try {
      cypher("CREATE CONSTRAINT IF NOT EXISTS FOR (n:T) REQUIRE " + requirement);
    } finally {
      type().getEvents().unregisterListener(counter);
    }
    assertThat(read[0]).isZero();
    assertThat(constraints()).isEqualTo(1);
  }

  /** The text a constraint records its type with reads back as the type. */
  @ParameterizedTest
  @ValueSource(strings = { "INTEGER", "ZONED DATETIME", "LIST", "LIST<STRING NOT NULL>", "LIST<LOCAL DATETIME>", "VECTOR<FLOAT32>(768)",
      "STRING NOT NULL", "LIST<FLOAT NOT NULL> NOT NULL" })
  void theRecordedTypeIsReadBack(final String text) {
    final CypherTypeName read = CypherTypeName.fromText(text);
    assertThat(read.toString()).isEqualTo(text);
    assertThat(read.name()).isEqualTo(text.startsWith("LIST") ? "LIST" : text.startsWith("VECTOR") ? "VECTOR" : text.replace(" NOT NULL", ""));
    assertThat(CypherTypeName.fromText("VECTOR<FLOAT32>(x)")).isNull();
  }

  private final class Commit {
    private Future<?> result;
    private boolean   blocked;
    private int       readsBefore;

    private void startOnceReading(final int bucketId, final RID rid) {
      if (result != null || rid.getBucketId() != bucketId || readsBefore-- > 0)
        return;
      final Thread[] committer = new Thread[1];
      result = otherThread.submit(() -> {
        committer[0] = Thread.currentThread();
        database.commit();
      });
      // It is over if nothing excludes it, or it waits for the end of the statement: not known yet in any other state
      await().atMost(60, TimeUnit.SECONDS).until(() -> result.isDone() || committer[0] != null && waitsForTheDatabaseLock(committer[0]));
      blocked = !result.isDone();
    }
  }

  private static boolean waitsForTheDatabaseLock(final Thread thread) {
    return thread.getState() == Thread.State.WAITING && Arrays.stream(thread.getStackTrace())
        .anyMatch(frame -> frame.getClassName().equals(RWLockContext.class.getName()) && "readLock".equals(frame.getMethodName()));
  }

  private boolean isInTheSchemaSession() {
    return Arrays.stream(Thread.currentThread().getStackTrace()).anyMatch(frame -> "recordCheckedChange".equals(frame.getMethodName()));
  }

  private void createType(final String declaredAs) {
    database.command("sql", "CREATE VERTEX TYPE T BUCKETS 3").close();
    if (declaredAs != null)
      database.command("sql", "CREATE PROPERTY T.p " + declaredAs).close();
  }

  /** One record per bucket, all with {@code expression} as their value, or 1, 2 and 3 when it is null. */
  private void storeInEveryBucket(final String expression) {
    database.transaction(() -> {
      for (int i = 0; i < 3; i++)
        try (final ResultSet value = database.query("opencypher", "RETURN " + (expression != null ? expression : "" + (i + 1)) + " AS v")) {
          database.newVertex("T").set("p", value.next().<Object>getProperty("v"))
              .save(type().getBuckets(false).get(i).getName());
        }
    });
  }

  private int lastBucketId() {
    return type().getBucketIds(false).getLast();
  }

  private DocumentType type() {
    return database.getSchema().getType("T");
  }

  private void assertNothingWasDeclared() {
    assertThat(type().getPropertyIfExists("p")).isNull();
    assertThat(type().getPropertyIfExists("q")).isNull();
    assertThat(type().getAllIndexes(false)).isEmpty();
    assertThat(type().getCustomKeys()).isEmpty();
  }

  private long storedRecords() {
    return count("MATCH (n:T) RETURN count(n) AS total");
  }

  private long storedValuesOf(final String predicate) {
    return count("MATCH (n:T) WHERE " + predicate + " RETURN count(n) AS total");
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().<Number>getProperty("total").longValue();
    }
  }

  private long constraints() {
    try (final ResultSet rs = database.query("opencypher", "SHOW CONSTRAINTS")) {
      return rs.stream().count();
    }
  }

  private void cypher(final String statement) {
    database.command("opencypher", statement, Map.of()).close();
  }

  private void beginOnTheOtherThread(final String statement) throws Exception {
    onTheOtherThread(() -> {
      database.begin();
      cypher(statement);
      return null;
    });
  }

  private void commitOnTheOtherThread() throws Exception {
    onTheOtherThread(() -> {
      database.commit();
      return null;
    });
  }

  private void assertCommitIsRefused() {
    assertThatThrownBy(this::commitOnTheOtherThread).isInstanceOf(ValidationException.class);
  }

  private void onTheOtherThread(final Callable<Void> work) throws Exception {
    try {
      otherThread.submit(work).get(60, TimeUnit.SECONDS);
    } catch (final ExecutionException e) {
      if (e.getCause() instanceof RuntimeException cause)
        throw cause;
      throw e;
    }
  }
}
