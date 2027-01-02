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


import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.MaterializedViewRefreshMode;
import com.arcadedb.schema.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15660: a schema change on the leader waits for the commits past the recording-session gate at most the quorum timeout, and
 * then went on. A commit between its phase 1 and the publication of its pages had already asked which indexes and views were
 * registered since it began, and what the schema change scanned lacked its records: the new index missed their entries (a UNIQUE one
 * then accepted a duplicate) and the new view said VALID without their rows. The schema change is refused now, retryably and with
 * nothing changed.
 * <p>
 * The commit is parked past its phase 1 and before its entry is dispatched, where neither its pages nor a reservation of them exist.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue15660SchemaChangeOverUnpublishedCommitTest extends BaseRaftHATest {
  private static final String TYPE         = "Issue15660";
  private static final String COMMITTER    = "issue15660-commit";
  private static final long   SHORT_WAIT   = 300L;
  private static final long   WAIT_SECONDS = 60L;

  private final CountDownLatch             parked        = new CountDownLatch(1);
  private final CountDownLatch             release       = new CountDownLatch(1);
  private final AtomicReference<Throwable> commitFailure = new AtomicReference<>();

  private int      leader;
  private Database db;
  private Thread   committer;

  @Override
  protected int getServerCount() {
    return 2;
  }

  @Override
  protected void populateDatabase() {
  }

  @BeforeEach
  void createTypeAndParkingHook() {
    leader = requireLeaderIndex();
    db = getServerDatabase(leader, getDatabaseName());
    db.command("sql", "CREATE DOCUMENT TYPE " + TYPE + " BUCKETS 1").close();
    db.command("sql", "CREATE PROPERTY " + TYPE + ".k STRING").close();
    insert("seed");

    RaftReplicatedDatabase.TEST_PRE_DISPATCH_HOOK = name -> {
      if (!COMMITTER.equals(Thread.currentThread().getName()))
        return;
      parked.countDown();
      try {
        release.await(2 * WAIT_SECONDS, TimeUnit.SECONDS);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    };
  }

  @AfterEach
  void releaseTheCommit() throws InterruptedException {
    release.countDown();
    if (committer != null)
      committer.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
    RaftReplicatedDatabase.TEST_PRE_DISPATCH_HOOK = null;
  }

  @ParameterizedTest
  @ValueSource(strings = { "UNIQUE", "NOTUNIQUE" })
  void anIndexIsNotBuiltOverACommitThatIsNotPublished(final String indexType) throws Exception {
    final String createIndex = "CREATE INDEX ON " + TYPE + " (k) " + indexType;
    parkACommit();

    assertRefused(() -> db.command("sql", createIndex).close());
    assertThat(db.getSchema().getType(TYPE).getAllIndexes(false)).as("nothing was created").isEmpty();

    finishTheCommit();
    db.command("sql", createIndex).close();
    assertEveryRecordIsIndexed();
    if ("UNIQUE".equals(indexType))
      assertThatThrownBy(() -> insert("parked")).isInstanceOf(DuplicatedKeyException.class);
  }

  /** A caller that already holds the write lock cannot wait for the commits to end, but it can for their publication. */
  @Test
  void anIndexBuiltUnderAWriteLockOfTheCallerIsNotBuiltOverACommitThatIsNotPublished() throws Exception {
    final String createIndex = "CREATE INDEX ON " + TYPE + " (k) UNIQUE";
    parkACommit();

    assertRefused(() -> ((DatabaseInternal) db).executeInWriteLock(() -> {
      db.command("sql", createIndex).close();
      return null;
    }));
    assertThat(db.getSchema().getType(TYPE).getAllIndexes(false)).as("nothing was created").isEmpty();

    finishTheCommit();
    db.command("sql", createIndex).close();
    assertEveryRecordIsIndexed();
  }

  @Test
  void aMaterializedViewIsNotFilledOverACommitThatIsNotPublished() throws Exception {
    final String createView = "CREATE MATERIALIZED VIEW Issue15660View AS SELECT k FROM " + TYPE + " REFRESH INCREMENTAL";
    parkACommit();

    assertRefused(() -> db.command("sql", createView).close());
    assertThat(db.getSchema().existsMaterializedView("Issue15660View")).as("nothing was created").isFalse();

    finishTheCommit();
    db.command("sql", createView).close();
    assertThat(count("SELECT count(*) AS c FROM Issue15660View")).isEqualTo(2L);
  }

  @Test
  void aMaterializedViewIsNotMadeIncrementalOverACommitThatIsNotPublished() throws Exception {
    db.command("sql", "CREATE MATERIALIZED VIEW Issue15660View AS SELECT k FROM " + TYPE + " REFRESH MANUAL").close();
    final String alterView = "ALTER MATERIALIZED VIEW Issue15660View REFRESH INCREMENTAL";
    parkACommit();

    assertRefused(() -> db.command("sql", alterView).close());
    assertThat(db.getSchema().getMaterializedView("Issue15660View").getRefreshMode()).as("nothing was changed")
        .isEqualTo(MaterializedViewRefreshMode.MANUAL);

    finishTheCommit();
    db.command("sql", alterView).close();
    assertThat(count("SELECT count(*) AS c FROM Issue15660View")).isEqualTo(2L);
  }

  /**
   * CREATE TYPE holds the write lock before its session opens. The commit needs the read lock to end, so waiting for its end could
   * only run out the quorum timeout; waiting for its publication does not. The timeout is above the time the test waits.
   */
  @Test
  void aTypeIsCreatedAsSoonAsTheCommitIsPublished() throws Exception {
    quorumTimeout(3 * TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
    parkACommit();

    final AtomicReference<Throwable> ddlFailure = new AtomicReference<>();
    final Thread ddl = new Thread(() -> {
      try {
        db.command("sql", "CREATE DOCUMENT TYPE Issue15660Other").close();
      } catch (final Throwable t) {
        ddlFailure.set(t);
      }
    }, "issue15660-ddl");
    ddl.start();
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
    while (Arrays.stream(ddl.getStackTrace()).noneMatch(f -> f.getMethodName().equals("awaitPublicationOfPreparedCommits"))) {
      assertThat(ddl.isAlive()).as("the schema change waits for the commit: %s", ddlFailure.get()).isTrue();
      // noopengrep: test-asserts-raw-wall-clock - a hang detector for a polled condition, no latency of the code under test is bounded
      assertThat(System.nanoTime()).as("the schema change reached its wait").isLessThan(deadline);
      Thread.sleep(5);
    }

    release.countDown();
    ddl.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
    assertThat(ddl.isAlive()).as("the schema change ends once the commit is published, not at the quorum timeout").isFalse();
    assertThat(ddlFailure.get()).isNull();
    finishTheCommit();
    assertThat(db.getSchema().existsType("Issue15660Other")).isTrue();
    assertThat(db.countType(TYPE, false)).isEqualTo(2L);
  }

  /** An interruption ends the wait as the timeout does: the commit is no more published for it. */
  @Test
  void anInterruptedWaitRefusesTheSchemaChangeToo() throws Exception {
    parkACommit();

    Thread.currentThread().interrupt();
    try {
      assertThatThrownBy(() -> db.getSchema().getType(TYPE).createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "k"))
          .isInstanceOf(NeedRetryException.class).hasMessageContaining("interrupted");
      assertThat(Thread.currentThread().isInterrupted()).as("the interruption is kept").isTrue();
    } finally {
      Thread.interrupted();
    }
    assertThat(db.getSchema().getType(TYPE).getAllIndexes(false)).isEmpty();
    assertThat(isDatabaseQuarantined(leader, getDatabaseName())).isFalse();
    finishTheCommit();
  }

  private void parkACommit() throws InterruptedException {
    committer = new Thread(() -> {
      try {
        insert("parked");
      } catch (final Throwable t) {
        commitFailure.set(t);
      }
    }, COMMITTER);
    committer.start();
    assertThat(parked.await(WAIT_SECONDS, TimeUnit.SECONDS)).as("the commit is past its phase 1").isTrue();
  }

  private void finishTheCommit() throws InterruptedException {
    release.countDown();
    committer.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
    assertThat(committer.isAlive()).isFalse();
    assertThat(commitFailure.get()).as("the parked commit").isNull();
  }

  private void assertRefused(final Runnable schemaChange) {
    final Object timeout = quorumTimeout(SHORT_WAIT);
    try {
      assertThatThrownBy(schemaChange::run).isInstanceOf(NeedRetryException.class).hasMessageContaining("being committed");
    } finally {
      quorumTimeout(timeout);
    }
    assertThat(isDatabaseQuarantined(leader, getDatabaseName())).as("a refusal that changed nothing quarantines nothing").isFalse();
    assertThat(((DatabaseInternal) db).getFileManager().getRecordedChanges()).as("the session is released").isNull();
  }

  private Object quorumTimeout(final Object value) {
    final Object previous = getServer(leader).getConfiguration().getValue(GlobalConfiguration.HA_QUORUM_TIMEOUT);
    getServer(leader).getConfiguration().setValue(GlobalConfiguration.HA_QUORUM_TIMEOUT, value);
    return previous;
  }

  private void insert(final String key) {
    db.transaction(() -> db.newDocument(TYPE).set("k", key).save(), false, 1);
  }

  private void assertEveryRecordIsIndexed() {
    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++) {
      final Database onServer = getServerDatabase(i, getDatabaseName());
      onServer.transaction(() -> {
        for (final String key : new String[] { "seed", "parked" })
          assertThat(onServer.lookupByKey(TYPE, "k", key).hasNext()).as("'%s' is in the index", key).isTrue();
      });
    }
  }

  private long count(final String query) {
    try (final ResultSet rs = db.query("sql", query)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }
}
