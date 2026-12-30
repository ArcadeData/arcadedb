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
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.database.BaseRecord;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.RWLockContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * ALTER PROPERTY and CREATE PROPERTY check the records already committed, and cannot read the ones another transaction has written and
 * not committed yet (issue #14770). That transaction then committed records the schema forbids: no later update of them was accepted, and
 * MANDATORY and NOTNULL no longer meant that an index holds every record.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class ConstraintDeclaredUnderOpenTransactionTest extends TestHelper {
  private final ExecutorService otherThread = Executors.newSingleThreadExecutor();

  @AfterEach
  void stopTheOtherThread() {
    otherThread.shutdownNow();
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', value = { "MAX 10|n = 50", "MIN 10|n = 1", "MANDATORY true|s = 'a'", "NOTNULL true|n = null" })
  void anInsertThatViolatesTheConstraintIsRefused(final String constraint, final String values) throws Exception {
    createType();
    beginOnTheOtherThread("INSERT INTO D SET " + values);
    sql("ALTER PROPERTY D.n " + constraint);

    checkCommitIsRefused(ValidationException.Kind.valueOf(kindOf(constraint)));
    assertThat(storedRecords("D")).isZero();
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', value = { "MAX 10|SET n = 50", "MIN 3|SET n = 1", "MANDATORY true|REMOVE n", "NOTNULL true|SET n = null" })
  void anUpdateThatViolatesTheConstraintIsRefused(final String constraint, final String change) throws Exception {
    createType();
    database.transaction(() -> sql("INSERT INTO D SET n = 5"));
    beginOnTheOtherThread("UPDATE D " + change);
    sql("ALTER PROPERTY D.n " + constraint);

    checkCommitIsRefused(ValidationException.Kind.valueOf(kindOf(constraint)));
    assertThat(database.query("sql", "SELECT FROM D WHERE n = 5").stream().count()).isEqualTo(1);
  }

  @Test
  void aRegexpIsCheckedOnInsertsAndUpdates() throws Exception {
    createType();
    beginOnTheOtherThread("INSERT INTO D SET s = 'a1'");
    sql("ALTER PROPERTY D.s REGEXP '[a-z]+'");
    checkCommitIsRefused(ValidationException.Kind.REGEXP);

    sql("ALTER PROPERTY D.s REGEXP null");
    database.transaction(() -> sql("INSERT INTO D SET s = 'a'"));
    beginOnTheOtherThread("UPDATE D SET s = 'a1'");
    sql("ALTER PROPERTY D.s REGEXP '[a-z]+'");
    checkCommitIsRefused(ValidationException.Kind.REGEXP);
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', value = { "INTEGER|x = 'abc'|TYPE", "INTEGER (MAX 10)|x = 50|MAX", "INTEGER (MANDATORY true)|s = 'a'|MANDATORY" })
  void aPropertyIsCreated(final String declaration, final String values, final String kind) throws Exception {
    createType();
    beginOnTheOtherThread("INSERT INTO D SET " + values);
    sql("CREATE PROPERTY D.x " + declaration);

    checkCommitIsRefused(ValidationException.Kind.valueOf(kind));
    // what the issue saw fail afterwards
    sql("CREATE INDEX ON D (x) NOTUNIQUE");
  }

  /** The constraint is declared on the super type, and holds the records of the sub type. */
  @Test
  void theConstraintIsInherited() throws Exception {
    createType();
    sql("CREATE DOCUMENT TYPE E EXTENDS D");
    beginOnTheOtherThread("INSERT INTO E SET n = 50");
    sql("ALTER PROPERTY D.n MAX 10");
    checkCommitIsRefused(ValidationException.Kind.MAX);

    beginOnTheOtherThread("INSERT INTO E SET x = 'abc'");
    sql("CREATE PROPERTY D.x INTEGER");
    checkCommitIsRefused(ValidationException.Kind.TYPE);
  }

  /** The name a rename moves the constraints to is a declaration the values under it were not held to. */
  @Test
  void thePropertyIsRenamed() throws Exception {
    createType();
    sql("ALTER PROPERTY D.n MAX 10");
    beginOnTheOtherThread("INSERT INTO D SET m = 50");
    sql("ALTER PROPERTY D.n NAME m");
    checkCommitIsRefused(ValidationException.Kind.MAX);
  }

  @Test
  void whatConformsCommits() throws Exception {
    createType();
    sql("CREATE DOCUMENT TYPE Other");
    database.transaction(() -> sql("INSERT INTO D SET n = 5, s = 'old'"));
    onTheOtherThread(() -> {
      database.begin();
      sql("INSERT INTO D SET n = 7, x = 3, s = 'new'");
      sql("UPDATE D SET n = 6 WHERE s = 'old'");
      // of a type nothing is declared on
      sql("INSERT INTO Other SET n = 5000, x = 'abc'");
      // violated the constraint, and does not any more
      sql("INSERT INTO D SET n = 60, x = 1, s = 'fixed'");
      sql("UPDATE D SET n = 6 WHERE s = 'fixed'");
      sql("INSERT INTO D SET n = 60, s = 'gone'");
      sql("DELETE FROM D WHERE s = 'gone'");
      return null;
    });
    sql("ALTER PROPERTY D.n MAX 10");
    sql("ALTER PROPERTY D.n MANDATORY true");
    sql("CREATE PROPERTY D.x INTEGER");

    commitOnTheOtherThread();
    assertThat(storedRecords("D")).isEqualTo(3);
    assertThat(storedRecords("Other")).isEqualTo(1);
  }

  /** A constraint taken away while the transaction was open refuses nothing, nor does a READONLY property the record was created with. */
  @Test
  void aConstraintTakenAwayRefusesNothing() throws Exception {
    createType();
    sql("CREATE PROPERTY D.r INTEGER (READONLY true)");
    beginOnTheOtherThread("INSERT INTO D SET n = 50, r = 1");
    sql("ALTER PROPERTY D.n MAX 10");
    sql("ALTER PROPERTY D.n MAX null");
    sql("ALTER PROPERTY D.s MAX 5");

    commitOnTheOtherThread();
    assertThat(storedRecords("D")).isEqualTo(1);
  }

  /** The transaction holds only the identity of its records when it does not read its own writes. */
  @Test
  void aTransactionThatDoesNotReadItsWritesIsCheckedToo() throws Exception {
    createType();
    database.setReadYourWrites(false);
    try {
      beginOnTheOtherThread("INSERT INTO D SET n = 50");
      sql("ALTER PROPERTY D.n MAX 10");
      checkCommitIsRefused(ValidationException.Kind.MAX);
    } finally {
      database.setReadYourWrites(true);
    }
  }

  /** What is checked is what the commit writes, not what was assigned to the object of a new record and never saved. */
  @Test
  void aValueThatWasNotSavedDoesNotCount() throws Exception {
    createType();
    onTheOtherThread(() -> {
      database.begin();
      final MutableDocument document = database.newDocument("D").set("n", 5);
      document.save();
      document.set("n", 50);
      return null;
    });
    sql("ALTER PROPERTY D.n MAX 10");
    commitOnTheOtherThread();
    assertThat(database.query("sql", "SELECT FROM D WHERE n = 5").stream().count()).isEqualTo(1);
  }

  /** The commit computes the derived properties of a record assigned after its save again: what it writes is what counts, not what it held. */
  @ParameterizedTest
  @CsvSource({ "four, two, true", "two, four, false" })
  void aDerivedPropertyIsCheckedAsTheCommitWritesIt(final String saved, final String assigned, final boolean accepted) throws Exception {
    createType();
    sql("CREATE PROPERTY D.upper STRING");
    database.getSchema().getEmbedded().setDerivedPropertiesProvider(
        type -> "D".equals(type.getName()) ? record -> record.set("upper", record.getString("name").toUpperCase(Locale.ENGLISH)) : null);
    final RID[] stored = new RID[1];
    database.transaction(() -> stored[0] = database.newDocument("D").set("name", "one").save().getIdentity());
    onTheOtherThread(() -> {
      database.begin();
      final MutableDocument document = stored[0].asDocument(true).modify();
      document.set("name", saved).save();
      document.set("name", assigned);
      return null;
    });
    sql("ALTER PROPERTY D.upper MAX 3");

    if (accepted)
      commitOnTheOtherThread();
    else
      checkCommitIsRefused(ValidationException.Kind.MAX_LENGTH);
    assertThat(stored[0].asDocument().getString("upper")).isEqualTo(accepted ? "TWO" : "ONE");
  }

  /** What the derived properties are computed from is refused for what it is, not for what the computation makes of it. */
  @Test
  void aDerivedPropertyCannotBeComputed() throws Exception {
    createType();
    sql("CREATE PROPERTY D.name STRING");
    sql("ALTER PROPERTY D.name MANDATORY true");
    database.getSchema().getEmbedded().setDerivedPropertiesProvider(
        type -> "D".equals(type.getName()) ? record -> record.set("upper", record.getString("name").toUpperCase(Locale.ENGLISH)) : null);
    final RID[] stored = new RID[1];
    database.transaction(() -> stored[0] = database.newDocument("D").set("name", "one").save().getIdentity());
    onTheOtherThread(() -> {
      database.begin();
      final MutableDocument document = stored[0].asDocument(true).modify();
      document.set("name", "two").save();
      document.remove("name");
      return null;
    });
    sql("ALTER PROPERTY D.n MAX 10");
    checkCommitIsRefused(ValidationException.Kind.MANDATORY);
    assertThat(stored[0].asDocument().getString("upper")).isEqualTo("ONE");
  }

  /** The commit owes the index the entries of its records, which hold a value the declaration refuses: that refusal is what is told. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "INSERT INTO D SET x = 'abc' | CREATE PROPERTY D.x INTEGER | CREATE INDEX ON D (x) NOTUNIQUE | TYPE",
      "INSERT INTO D SET s = 'a' | ALTER PROPERTY D.n MANDATORY true | CREATE INDEX ON D (n) UNIQUE NULL_STRATEGY ERROR | MANDATORY",
      "UPDATE D SET x = 'abc' | CREATE PROPERTY D.x INTEGER | CREATE INDEX ON D (x) NOTUNIQUE | TYPE" })
  void anIndexIsCreatedOnThePropertyToo(final String write, final String declaration, final String index, final String kind)
      throws Exception {
    createType();
    database.transaction(() -> sql("INSERT INTO D SET n = 5"));
    beginOnTheOtherThread(write);
    sql(declaration);
    sql(index);
    checkCommitIsRefused(ValidationException.Kind.valueOf(kind));
    assertThat(storedRecords("D")).isEqualTo(1);
    database.transaction(() -> sql("INSERT INTO D SET n = 6"));
    assertThat(database.query("sql", "SELECT FROM D WHERE n = 6").stream().count()).isEqualTo(1);
  }

  /** Whoever creates a record may not read it: the check asks for no permission the create did not ask. */
  @Test
  void aUserThatCannotReadIsChecked() throws Exception {
    createType();
    for (final int value : new int[] { 5, 9 }) {
      onTheOtherThread(() -> {
        database.begin();
        DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(new CreateOnlyUser());
        database.newDocument("D").set("n", value).save();
        return null;
      });
      sql("ALTER PROPERTY D.n MAX " + (value == 5 ? 10 : 8));
      if (value == 5)
        commitOnTheOtherThread();
      else
        checkCommitIsRefused(ValidationException.Kind.MAX);
    }
    assertThat(storedRecords("D")).isEqualTo(1);
  }

  /**
   * The Java schema API checks no stored record, so a stored one can violate the constraint already. An edge attached to it changes none of
   * its properties and commits; an update of a property is refused, as it is when it is saved after the declaration.
   */
  @Test
  void aRecordThatViolatedTheConstraintAlready() throws Exception {
    sql("CREATE VERTEX TYPE V");
    sql("CREATE PROPERTY V.n INTEGER");
    sql("CREATE EDGE TYPE L");
    final RID[] stored = new RID[1];
    database.transaction(() -> stored[0] = database.newVertex("V").set("n", 50).save().getIdentity());

    onTheOtherThread(() -> {
      database.begin();
      final MutableVertex target = database.newVertex("V").set("n", 5).save();
      final Vertex source = stored[0].asVertex();
      assertThat(source.getInteger("n")).isEqualTo(50);
      source.newEdge("L", target);
      return null;
    });
    database.getSchema().getType("V").getProperty("n").setMax("10");
    commitOnTheOtherThread();
    assertThat(storedRecords("L")).isEqualTo(1);

    database.getSchema().getType("V").getProperty("n").setMax(null);
    beginOnTheOtherThread("UPDATE " + stored[0] + " SET other = 1");
    database.getSchema().getType("V").getProperty("n").setMax("10");
    checkCommitIsRefused(ValidationException.Kind.MAX);
  }

  /** A new vertex an edge is attached to is written by the update of its edge list, and its properties are as new as it is. */
  @Test
  void aNewVertexWithAnEdgeIsChecked() throws Exception {
    sql("CREATE VERTEX TYPE V");
    sql("CREATE PROPERTY V.n INTEGER");
    sql("CREATE EDGE TYPE L");
    onTheOtherThread(() -> {
      database.begin();
      final MutableVertex source = database.newVertex("V").set("n", 50).save();
      source.newEdge("L", database.newVertex("V").set("n", 5).save());
      return null;
    });
    sql("ALTER PROPERTY V.n MAX 10");
    checkCommitIsRefused(ValidationException.Kind.MAX);
  }

  /** A transaction that declares the constraint itself, over its own records and before others. */
  @Test
  void theTransactionThatDeclaresTheConstraintCommits() {
    createType();
    database.transaction(() -> {
      sql("INSERT INTO D SET n = 5");
      sql("ALTER PROPERTY D.n MAX 10");
      sql("CREATE PROPERTY D.x INTEGER (MIN 1)");
      sql("INSERT INTO D SET n = 6, x = 2");
    }, false, 1);
    assertThat(storedRecords("D")).isEqualTo(2);
  }

  /** No transaction commits between the check of the stored records and the declaration. */
  @Test
  void aCommitDuringTheCheckOfTheStoredRecords() throws Exception {
    sql("CREATE DOCUMENT TYPE D BUCKETS 3");
    sql("CREATE PROPERTY D.n INTEGER");
    database.transaction(() -> {
      for (int i = 0; i < 3; i++)
        sql("INSERT INTO D SET n = 5");
    });
    final int lastBucket = database.getSchema().getType("D").getBucketIds(false).get(2);
    // In the first bucket, which the check has passed when it reads the last one
    final Thread[] committer = new Thread[1];
    final boolean[] blocked = new boolean[1];
    onTheOtherThread(() -> {
      committer[0] = Thread.currentThread();
      database.begin();
      database.newDocument("D").set("n", 50).save(database.getSchema().getType("D").getBuckets(false).getFirst().getName());
      return null;
    });

    final Future<?>[] commit = new Future<?>[1];
    final AfterRecordReadListener duringTheCheck = record -> {
      if (commit[0] == null && record.getIdentity().getBucketId() == lastBucket) {
        commit[0] = otherThread.submit(() -> database.commit());
        // It is over if nothing excludes it, or it waits for the end of the statement: not known yet in any other state
        await().atMost(60, TimeUnit.SECONDS).until(() -> commit[0].isDone() || waitsForTheDatabaseLock(committer[0]));
        blocked[0] = !commit[0].isDone();
      }
      return record;
    };
    database.getSchema().getType("D").getEvents().registerListener(duringTheCheck);
    try {
      sql("ALTER PROPERTY D.n MAX 10");
    } finally {
      database.getSchema().getType("D").getEvents().unregisterListener(duringTheCheck);
    }

    assertThat(commit[0]).isNotNull();
    assertThat(blocked[0]).as("the commit waited for the statement").isTrue();
    assertThatThrownBy(() -> commit[0].get(60, TimeUnit.SECONDS)).hasCauseInstanceOf(ValidationException.class);
    assertThat(storedRecords("D")).isEqualTo(3);
  }

  /** An update is validated before it takes the lock that excludes a schema change, and again when a declaration came in between. */
  @Test
  void theConstraintIsDeclaredBetweenTheValidationAndTheWrite() {
    createType();
    final RID[] stored = new RID[1];
    database.transaction(() -> stored[0] = database.newDocument("D").set("n", 5).save().getIdentity());

    database.begin();
    final Document read = stored[0].asDocument(true);
    final MutableDocument update = new DeclaresOnceValidated(read, () -> onTheOtherThread(() -> {
      sql("ALTER PROPERTY D.n MAX 10");
      return null;
    }));
    update.set("n", 50);
    assertThatThrownBy(update::save).isInstanceOf(ValidationException.class);
    database.rollback();
    assertThat(stored[0].asDocument().getInteger("n")).isEqualTo(5);
  }

  /** A statement refused over the stored records declares nothing, for the open transactions either. */
  @Test
  void aRefusedStatementRefusesNoCommit() throws Exception {
    createType();
    database.transaction(() -> sql("INSERT INTO D SET n = 50, x = 'abc'"));
    beginOnTheOtherThread("INSERT INTO D SET n = 60, x = 'def'");
    assertThatThrownBy(() -> sql("ALTER PROPERTY D.n MAX 10")).isInstanceOf(ValidationException.class);
    assertThatThrownBy(() -> sql("CREATE PROPERTY D.x INTEGER")).isInstanceOf(ValidationException.class);
    assertThat(database.getSchema().getType("D").getProperty("n").getMax()).isNull();

    commitOnTheOtherThread();
    assertThat(storedRecords("D")).isEqualTo(2);
  }

  /** The asynchronous executor writes its updates to their pages at once, and validates without the lock. */
  @Test
  void theAsynchronousWritesAreChecked() throws Exception {
    createType();
    final RID[] stored = new RID[1];
    database.transaction(() -> stored[0] = database.newDocument("D").set("n", 5).save().getIdentity());
    final AtomicInteger errors = new AtomicInteger();
    database.async().setParallelLevel(1);
    database.async().setCommitEvery(1_000);
    database.async().onError(e -> errors.incrementAndGet());

    final CountDownLatch updated = new CountDownLatch(1);
    database.async().updateRecord(stored[0].asDocument().modify().set("n", 50), record -> updated.countDown());
    assertThat(updated.await(60, TimeUnit.SECONDS)).isTrue();
    sql("ALTER PROPERTY D.n MAX 10");
    database.async().waitCompletion();
    assertThat(errors.get()).isPositive();
    assertThat(stored[0].asDocument().getInteger("n")).isEqualTo(5);

    errors.set(0);
    final CountDownLatch created = new CountDownLatch(1);
    database.async().createRecord(database.newDocument("D").set("n", 9), record -> created.countDown());
    assertThat(created.await(60, TimeUnit.SECONDS)).isTrue();
    sql("ALTER PROPERTY D.n MAX 8");
    database.async().waitCompletion();
    assertThat(errors.get()).isPositive();
    assertThat(storedRecords("D")).isEqualTo(1);
  }

  /** A replica receives the declaration by reading the schema again, which replaces every type and property. */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void theDeclarationComesWithAReloadOfTheSchema(final boolean incremental) throws Exception {
    createType();
    beginOnTheOtherThread("INSERT INTO D SET n = 50");
    reloadWith(incremental, new JSONObject().put("max", "10"));
    assertThat(database.getSchema().getType("D").getProperty("n").getMax()).isEqualTo("10");
    checkCommitIsRefused(ValidationException.Kind.MAX);
  }

  /** A document read before the reload is held by its save to what the type declares since, as where the statement ran (issue #16329). */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aDocumentReadBeforeTheReloadIsSavedAfterIt(final boolean incremental) throws Exception {
    createType();
    final RID[] stored = new RID[1];
    database.transaction(() -> stored[0] = database.newDocument("D").set("n", 5).save().getIdentity());
    final MutableDocument[] read = new MutableDocument[1];
    onTheOtherThread(() -> {
      database.begin();
      read[0] = stored[0].asDocument(true).modify();
      return null;
    });
    reloadWith(incremental, new JSONObject().put("max", "10"));

    onTheOtherThread(() -> {
      assertThatThrownBy(() -> read[0].set("n", 50).save()).isInstanceOf(ValidationException.class);
      database.rollback();
      return null;
    });
    assertThat(stored[0].asDocument().getInteger("n")).isEqualTo(5);
  }

  /** The reload comes in between the validation of an update and its write: validated again under the lock, against the new type. */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void theSchemaIsReloadedBetweenTheValidationAndTheWrite(final boolean incremental) {
    createType();
    final RID[] stored = new RID[1];
    database.transaction(() -> stored[0] = database.newDocument("D").set("n", 5).save().getIdentity());

    database.begin();
    final MutableDocument update = new DeclaresOnceValidated(stored[0].asDocument(true), () -> onTheOtherThread(() -> {
      reloadWith(incremental, new JSONObject().put("max", "10"));
      return null;
    }));
    assertThatThrownBy(() -> update.set("n", 50).save()).isInstanceOf(ValidationException.class);
    database.rollback();
    assertThat(stored[0].asDocument().getInteger("n")).isEqualTo(5);
  }

  /** The reload for another change neither forgets what was declared before it nor holds the transactions to what was not. */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aReloadKeepsWhatWasDeclaredBefore(final boolean incremental) throws Exception {
    createType();
    beginOnTheOtherThread("INSERT INTO D SET n = 50");
    sql("ALTER PROPERTY D.n MAX 10");
    reloadWith(incremental, new JSONObject().put("hidden", true));
    checkCommitIsRefused(ValidationException.Kind.MAX);

    final long declared = transactionManagerSequence();
    reloadWith(incremental, new JSONObject().put("hidden", false));
    assertThat(transactionManagerSequence()).isEqualTo(declared);
  }

  private long transactionManagerSequence() {
    return ((DatabaseInternal) database).getTransactionManager().getLastConstraintDeclaration();
  }

  private void reloadWith(final boolean incremental, final JSONObject attributes) throws Exception {
    final LocalSchema schema = database.getSchema().getEmbedded();
    final JSONObject json = new JSONObject(schema.toJSON().toString());
    final JSONObject property = json.getJSONObject("types").getJSONObject("D").getJSONObject("properties").getJSONObject("n");
    for (final String name : attributes.keySet())
      property.put(name, attributes.get(name));
    schema.update(json);
    if (incremental)
      assertThat(schema.loadIncremental(ComponentFile.MODE.READ_WRITE, Set.of(), Set.of())).isTrue();
    else
      schema.load(ComponentFile.MODE.READ_WRITE, true);
  }

  private static boolean waitsForTheDatabaseLock(final Thread thread) {
    return thread.getState() == Thread.State.WAITING && Arrays.stream(thread.getStackTrace())
        .anyMatch(frame -> frame.getClassName().equals(RWLockContext.class.getName()) && "readLock".equals(frame.getMethodName()));
  }

  private long storedRecords(final String typeName) {
    return database.query("sql", "SELECT count(@rid) AS total FROM " + typeName).next().<Number>getProperty("total").longValue();
  }

  private void createType() {
    sql("CREATE DOCUMENT TYPE D");
    sql("CREATE PROPERTY D.n INTEGER");
    sql("CREATE PROPERTY D.s STRING");
  }

  private void sql(final String statement) {
    database.command("sql", statement).close();
  }

  private static String kindOf(final String constraint) {
    final String keyword = constraint.substring(0, constraint.indexOf(' '));
    return "NOTNULL".equals(keyword) ? "NOT_NULL" : keyword;
  }

  private void beginOnTheOtherThread(final String statement) throws Exception {
    onTheOtherThread(() -> {
      database.begin();
      sql(statement);
      return null;
    });
  }

  private void commitOnTheOtherThread() throws Exception {
    onTheOtherThread(() -> {
      database.commit();
      return null;
    });
  }

  private void checkCommitIsRefused(final ValidationException.Kind kind) throws Exception {
    assertThatThrownBy(this::commitOnTheOtherThread).isInstanceOfSatisfying(ValidationException.class,
        e -> assertThat(e.getKind()).isEqualTo(kind));
    onTheOtherThread(() -> {
      assertThat(database.isTransactionActive()).isFalse();
      return null;
    });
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

  private static final class DeclaresOnceValidated extends MutableDocument {
    private ThrowingRunnable declaration;

    private DeclaresOnceValidated(final Document read, final ThrowingRunnable declaration) {
      super(read.getDatabase(), read.getType(), read.getIdentity(), ((BaseRecord) read).getBuffer().copyOfContent());
      this.declaration = declaration;
    }

    @Override
    public void validate() {
      super.validate();
      if (declaration == null)
        return;
      final ThrowingRunnable once = declaration;
      declaration = null;
      try {
        once.run();
      } catch (final Exception e) {
        throw new IllegalStateException(e);
      }
    }
  }

  @FunctionalInterface
  private interface ThrowingRunnable {
    void run() throws Exception;
  }

  private static final class CreateOnlyUser implements SecurityDatabaseUser {
    @Override
    public String getName() {
      return "writer";
    }

    @Override
    public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
      return true;
    }

    @Override
    public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
      return access != ACCESS.READ_RECORD;
    }

    @Override
    public boolean requestAccessOnType(final String typeName, final ACCESS access) {
      return access != ACCESS.READ_RECORD;
    }

    @Override
    public long getResultSetLimit() {
      return -1L;
    }

    @Override
    public long getReadTimeout() {
      return -1L;
    }
  }
}
