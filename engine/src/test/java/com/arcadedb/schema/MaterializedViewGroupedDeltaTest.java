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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.OrderedAfterCommitCallback;
import com.arcadedb.database.RID;
import com.arcadedb.event.BeforeRecordCreateListener;
import com.arcadedb.event.BeforeRecordDeleteListener;
import com.arcadedb.event.BeforeRecordUpdateListener;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Grouped materialized views maintained by delta (issue #11937): an INCREMENTAL view grouping one source type with decomposable
 * aggregates applies each commit's delta to the groups it changed, and is still equal to its defining query after every commit.
 */
// Several tests wait for threads: the timeout is a hang detector for them, not a bound on how long a pass may take
@Timeout(value = 10, unit = TimeUnit.MINUTES)
class MaterializedViewGroupedDeltaTest extends TestHelper {
  private static final String G_SUMS    = "SELECT cat, count(*) AS n, sum(v) AS s, avg(v) AS a, count(v) AS c FROM I GROUP BY cat";
  private static final String G_EXTREME =
      "SELECT cat, sub, min(v) AS mn, max(v) AS mx, max(name) AS mxn, min(w) AS mw FROM I WHERE v > -20 GROUP BY cat, sub";
  private static final String G_LONGS   = "SELECT sub, sum(w) AS sw, count(*) FROM I GROUP BY sub";
  private static final String G_LOOSE   = "SELECT k, count(*) AS n FROM I GROUP BY k";

  private static final Map<String, String> VIEWS = new LinkedHashMap<>();

  static {
    VIEWS.put("GSums", G_SUMS);
    VIEWS.put("GExtreme", G_EXTREME);
    VIEWS.put("GLongs", G_LONGS);
    VIEWS.put("GLoose", G_LOOSE);
  }

  private static final String[] CATS = { "a", "b", "c", "d", null };

  private final AtomicInteger uids = new AtomicInteger();

  @Test
  void eligibleShapesHaveAPlan() {
    createSource();
    for (final String query : VIEWS.values())
      assertThat(MaterializedViewGroupedPlan.of(database, query)).as(query).isNotNull();
    assertThat(MaterializedViewGroupedPlan.of(database, "SELECT cat AS c, count(*) FROM I GROUP BY cat")).isNotNull();
    assertThat(MaterializedViewGroupedPlan.of(database, "SELECT count(*) AS n FROM I GROUP BY cat")).isNotNull();
    assertThat(MaterializedViewGroupedPlan.of(database, "SELECT cat, COUNT(*) AS n FROM I WHERE name = 'x' AND v IS NOT NULL GROUP BY cat"))
        .isNotNull();
  }

  /** GROUP BY 1 groups by the first column of the select list (issue #14590), so the view keeps its delta pass and its rows. */
  @Test
  void aGroupByPositionKeepsTheDeltaPlan() {
    createSource();
    final String positional = "SELECT cat, count(*) AS n, sum(v) AS s FROM I GROUP BY 1";
    assertThat(MaterializedViewGroupedPlan.of(database, positional)).isNotNull();
    assertThat(MaterializedViewGroupedPlan.of(database, "SELECT cat AS c, count(*) AS n FROM I GROUP BY 1")).isNotNull();

    database.transaction(() -> {
      for (int i = 0; i < 50; i++)
        insert(CATS[i % CATS.length], i % 3, i, (long) i, "n" + i, null, "I");
    });
    final MaterializedViewImpl view = createView("GPos", positional);
    assertThat(view.isGroupedDelta()).isTrue();
    database.transaction(() -> insert("a", 0, 1, 1L, "x", null, "I"));
    database.transaction(() -> insert("new", 0, 5, 5L, "y", null, "I"));
    database.transaction(() -> database.command("sql", "DELETE FROM I WHERE cat = 'b'"));
    assertThat(viewRows("GPos")).containsExactlyInAnyOrderElementsOf(queryRows(positional));
    assertThat(viewRows("GPos")).hasSize(5);
  }

  /** The WHERE shapes that read the record and nothing else: a closed list, anything outside it keeps the full pass. */
  @Test
  void recordOnlyWhereShapesHaveAPlan() {
    createSource();
    for (final String where : List.of(//
        "v > 5", //
        "v >= 5 AND v <= 10", //
        "v <> 5 OR cat != 'a'", //
        "NOT (v > 5 OR cat = 'a')", //
        "(v > 5 AND cat = 'a') OR name = 'x'", //
        "v BETWEEN 1 AND 5", //
        "v IN [1, 2, 3]", //
        "cat IN ['a', 'b']", //
        "cat NOT IN ['a', 'b']", //
        "v + 1 > 5", //
        "v * 2 - 1 < 10", //
        "name LIKE 'n%'", //
        "name ILIKE 'N%'", //
        "v IS NULL", //
        "v IS NOT NULL", //
        "v IS DEFINED", //
        "v IS NOT DEFINED", //
        "@type = 'I'", //
        "@rid <> #1:0", //
        "true", //
        "v = null"))
      assertThat(MaterializedViewGroupedPlan.of(database, "SELECT cat, count(*) AS n FROM I WHERE " + where + " GROUP BY cat")).as(where)
          .isNotNull();
  }

  /**
   * A WHERE that reads anything but the properties of the record has no plan: a link followed (the linked record is not a source
   * record, and nothing refreshes the view when it changes), an element or a range of a list, an embedded value, a condition applied
   * to the elements of a list (which loads the records it holds), or any construct the list of record-only shapes does not name.
   */
  @Test
  void aWhereThatReadsMoreThanTheRecordHasNoPlan() {
    createSource();
    for (final String where : List.of(//
        "owner.active = true", // a link followed
        "owner.owner.active = true", //
        "tags[0] = 'x'", // an element of a list
        "tags[0-1] CONTAINS 'x'", // a range of a list
        "tags[name = 'x'] IS NOT NULL", // a condition applied to a list
        "address.city = 'x'", // an embedded value
        "tags CONTAINS (name = 'x')", // a condition applied to the elements, which are records
        "tags CONTAINS 'x'", //
        "tags CONTAINSALL ['x', 'y']", //
        "tags CONTAINSANY ['x', 'y']", //
        "m CONTAINSKEY 'x'", //
        "m CONTAINSVALUE 'x'", //
        "CASE WHEN v > 1 THEN 1 ELSE 0 END = 1", //
        "v > 1 AND owner.active = true", // nested in a conjunction
        "NOT (owner.active = true)", //
        "{'a': v}.a = 1", //
        "v = ?", // a parameter
        "v = :limit", //
        "name.length() > 2", //
        "sysdate() > 0", //
        "v > $parent.x")) {
      final String sql = "SELECT cat, count(*) AS n FROM I WHERE " + where + " GROUP BY cat";
      // a statement that does not parse has no plan either, which would make this vacuous
      assertThat(((DatabaseInternal) database).getStatementCache().get(sql)).as(where).isNotNull();
      assertThat(MaterializedViewGroupedPlan.of(database, sql)).as(where).isNull();
    }
  }

  @Test
  void ineligibleShapesHaveNoPlan() {
    createSource();
    for (final String query : List.of(//
        "SELECT cat, count(*) FROM I", // no GROUP BY
        "SELECT cat, count(*) AS n FROM I GROUP BY cat ORDER BY n", //
        "SELECT cat, count(*) AS n FROM I GROUP BY cat LIMIT 2", //
        "SELECT cat, count(DISTINCT v) AS n FROM I GROUP BY cat", //
        "SELECT cat, sum(v * 2) AS n FROM I GROUP BY cat", //
        "SELECT cat, sum(v) + 1 AS n FROM I GROUP BY cat", //
        "SELECT cat.toUpperCase() AS u, count(*) FROM I GROUP BY u", //
        "SELECT cat, name, count(*) FROM I GROUP BY cat", // a non-key, non-aggregate column
        "SELECT cat, count(*) FROM I WHERE name.length() > 2 GROUP BY cat", // a method in the WHERE
        "SELECT cat, count(*) FROM I WHERE sysdate() > 0 GROUP BY cat", // a function in the WHERE
        "SELECT cat, count(*) FROM I WHERE v IN (SELECT v FROM J) GROUP BY cat", // a subquery
        "SELECT cat, count(*) FROM (SELECT FROM I) GROUP BY cat", //
        "SELECT cat, count(*) FROM I WHERE v > $parent.x GROUP BY cat", //
        "SELECT sub AS cat, count(*) FROM I GROUP BY cat")) // GROUP BY an alias of another property
      assertThat(MaterializedViewGroupedPlan.of(database, query)).as(query).isNull();
  }

  /** The commit after the first one updates the one row of its group, and reads none of the source. */
  @Test
  void aSingleInsertUpdatesOneRowWithoutScanningTheSource() {
    createSource();
    database.transaction(() -> {
      for (int i = 0; i < 500; i++)
        insert(i % 5 == 0 ? null : CATS[i % 4], i % 3, i % 50, (long) i, "n" + i, null, "I");
    });
    final MaterializedViewImpl view = createView("GSums", G_SUMS);
    assertThat(view.isGroupedDelta()).isTrue();
    // the first commit builds the in-memory state
    database.transaction(() -> insert("a", 0, 1, 1L, "x", null, "I"));
    assertViewMatchesQuery("GSums");

    final AtomicInteger rowWrites = new AtomicInteger();
    final BeforeRecordUpdateListener countUpdates = record -> {
      rowWrites.incrementAndGet();
      return true;
    };
    final BeforeRecordCreateListener countCreates = record -> {
      rowWrites.incrementAndGet();
      return true;
    };
    final BeforeRecordDeleteListener countDeletes = record -> {
      rowWrites.incrementAndGet();
      return true;
    };
    final DocumentType backing = database.getSchema().getType("GSums");
    backing.getEvents().registerListener(countUpdates);
    backing.getEvents().registerListener(countCreates);
    backing.getEvents().registerListener(countDeletes);
    try {
      final long scansBefore = scans();
      database.transaction(() -> insert("b", 1, 7, 7L, "y", null, "I"));
      assertThat(rowWrites.get()).as("one group changed: one row written").isEqualTo(1);
      assertThat(scans()).as("the delta pass reads no source record").isEqualTo(scansBefore);

      rowWrites.set(0);
      database.transaction(() -> insert("zz", 1, 7, 7L, "y", null, "I"));
      assertThat(rowWrites.get()).as("a new group: one row created").isEqualTo(1);
      assertThat(scans()).isEqualTo(scansBefore);

      rowWrites.set(0);
      database.transaction(() -> database.command("sql", "UPDATE I SET cat = 'c', v = v + 1 WHERE cat = 'zz'"));
      assertThat(rowWrites.get()).as("a record moving to another group: two rows").isEqualTo(2);
      assertThat(scans()).isEqualTo(scansBefore);

      rowWrites.set(0);
      database.transaction(() -> {
        try (final ResultSet rs = database.query("sql", "SELECT FROM I WHERE cat = 'b' LIMIT 1")) {
          ((Document) rs.next().getRecord().get()).modify().set("v", 1000).save();
        }
      });
      assertThat(rowWrites.get()).as("an update within a group: one row").isEqualTo(1);
      database.transaction(() -> database.command("sql", "DELETE FROM I WHERE v = 1000"));
      assertThat(scans()).as("updates and deletes read no source record either").isEqualTo(scansBefore);
    } finally {
      backing.getEvents().unregisterListener(countUpdates);
      backing.getEvents().unregisterListener(countCreates);
      backing.getEvents().unregisterListener(countDeletes);
    }
    assertViewMatchesQuery("GSums");
  }

  @Test
  void deletingTheLastMemberOfAGroupRemovesItsRow() {
    createSource();
    createAllViews();
    database.transaction(() -> {
      insert("solo", 1, 5, 5L, "s", 1, "I");
      insert("a", 1, 5, 5L, "s", 1, "I");
    });
    assertAllViewsMatch();
    database.transaction(() -> database.command("sql", "DELETE FROM I WHERE cat = 'solo'"));
    assertAllViewsMatch();
    try (final ResultSet rs = database.query("sql", "SELECT FROM GSums WHERE cat = 'solo'")) {
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /** A record that leaves the WHERE, and one whose group changes, move between groups. */
  @Test
  void updatesMoveRecordsBetweenGroupsAndInAndOutOfTheWhere() {
    createSource();
    createAllViews();
    database.transaction(() -> {
      for (int i = 0; i < 20; i++)
        insert(CATS[i % 4], i % 3, i, (long) i, "n" + i, i % 2, "I");
    });
    database.transaction(() -> database.command("sql", "UPDATE I SET cat = 'b', v = -30 WHERE cat = 'a'"));
    assertAllViewsMatch();
    database.transaction(() -> database.command("sql", "UPDATE I SET v = 40 WHERE v = -30"));
    assertAllViewsMatch();
    database.transaction(() -> database.command("sql", "UPDATE I SET v = null, name = null, w = null WHERE cat = 'c'"));
    assertAllViewsMatch();
  }

  /**
   * The listener of a source type hears the BEFORE events of the records of its subtypes, the ones the view takes the state before an
   * update or a delete from: of a subtype that existed when the view was created, and of one created after it.
   */
  @Test
  void updatesAndDeletesOfRecordsOfSubtypesReachTheView() {
    createSource();
    database.transaction(() -> {
      for (int i = 0; i < 20; i++)
        insert(CATS[i % 4], i % 3, i, (long) i, "n" + i, i % 3, i % 2 == 0 ? "J" : "I");
    });
    createView("GSums", G_SUMS);
    database.transaction(() -> insert("a", 0, 1, 1L, "x", 1, "I"));
    assertViewMatchesQuery("GSums");

    database.transaction(() -> database.command("sql", "UPDATE J SET cat = 'moved', v = v + 1 WHERE sub = 0"));
    assertViewMatchesQuery("GSums");
    database.transaction(() -> database.command("sql", "DELETE FROM J WHERE cat = 'moved' LIMIT 2"));
    assertViewMatchesQuery("GSums");

    // a subtype created after the view
    database.transaction(() -> database.getSchema().buildDocumentType().withName("K").withSuperType("J").create());
    database.transaction(() -> insert("zz", 1, 5, 5L, "k", 1, "K"));
    assertViewMatchesQuery("GSums");
    database.transaction(() -> database.command("sql", "UPDATE K SET cat = 'zzz', v = 6"));
    assertViewMatchesQuery("GSums");
    database.transaction(() -> database.command("sql", "DELETE FROM K"));
    assertViewMatchesQuery("GSums");
  }

  /**
   * A removed value that may have been the {@code min} or the {@code max} of its group cannot be applied: the view is rebuilt from its
   * source, once, and the commits after it apply as deltas again. The fallback costs one pass of the defining query at most, never a
   * rebuild per commit.
   */
  @Test
  void losingTheExtremeOfAGroupRebuildsOnceAndTheNextCommitsAreDeltasAgain() {
    createSource();
    database.transaction(() -> {
      for (int i = 0; i < 60; i++)
        insert(CATS[i % 4], i % 3, i, (long) i, "n" + i, i % 3, "I");
    });
    final MaterializedViewImpl view = createView("GExtreme", G_EXTREME);
    database.transaction(() -> insert("a", 0, 1, 1L, "x", 1, "I"));
    assertViewMatchesQuery("GExtreme");

    final Object max;
    try (final ResultSet rs = database.query("sql", "SELECT max(v) AS mx FROM I WHERE cat = 'a' AND sub = 0 AND v > -20")) {
      max = rs.next().getProperty("mx");
    }
    final long scansBefore = scans();
    database.transaction(() -> database.command("sql", "DELETE FROM I WHERE cat = 'a' AND sub = 0 AND v = ?", max));
    assertViewMatchesQuery("GExtreme");
    // a rebuild scans the source, and the backing type whose records it writes the rows over: two scans
    assertThat(scans() - scansBefore).as("the lost extreme is one rebuild").isEqualTo(2);
    assertThat(view.groupedRuntime().groups()).isNotNull();

    for (int i = 0; i < 10; i++) {
      final int n = i;
      database.transaction(() -> insert("a", 0, 100 + n, 7L, "y", 1, "I"));
      assertViewMatchesQuery("GExtreme");
    }
    assertThat(scans() - scansBefore).as("the commits after it are deltas").isEqualTo(2);
  }

  @Test
  void rolledBackTransactionsDoNotReachTheView() {
    createSource();
    createAllViews();
    database.transaction(() -> insert("a", 1, 5, 5L, "s", 1, "I"));
    database.begin();
    insert("a", 1, 6, 6L, "t", 1, "I");
    database.command("sql", "DELETE FROM I WHERE cat = 'a'");
    database.rollback();
    assertAllViewsMatch();
    try (final ResultSet rs = database.query("sql", "SELECT n FROM GSums WHERE cat = 'a'")) {
      assertThat(rs.next().<Long>getProperty("n")).isEqualTo(1L);
    }
  }

  /** Values a delta cannot apply exactly (a double sum) leave the view on the full pass, and still equal to its query. */
  @Test
  void floatingPointValuesFallBackToTheFullPass() {
    database.transaction(() -> database.getSchema().createDocumentType("F"));
    database.transaction(() -> {
      for (int i = 0; i < 30; i++)
        database.newDocument("F").set("g", i % 3).set("x", i * 0.1).save();
    });
    final String query = "SELECT g, sum(x) AS s, count(*) AS n FROM F GROUP BY g";
    final MaterializedViewImpl view = createView("FV", query);
    assertThat(view.isGroupedDelta()).isTrue();
    for (int i = 0; i < 10; i++) {
      final int n = i;
      database.transaction(() -> database.newDocument("F").set("g", n % 3).set("x", n * 0.7).save());
      assertThat(viewRows("FV")).containsExactlyInAnyOrderElementsOf(queryRows(query));
    }
    database.transaction(() -> database.command("sql", "DELETE FROM F WHERE g = 1"));
    assertThat(viewRows("FV")).containsExactlyInAnyOrderElementsOf(queryRows(query));
    assertThat(view.groupedRuntime()).isNotNull();
    assertThat(view.groupedRuntime().groups()).as("out of the exact domain: the full pass").isNull();
  }

  /** An Integer total that overflows the int range is widened by the query in an order-dependent way: full pass. */
  @Test
  void integerSumNearTheIntRangeFallsBackToTheFullPass() {
    createSource();
    final MaterializedViewImpl view = createView("GSums", G_SUMS);
    database.transaction(() -> insert("a", 1, Integer.MAX_VALUE - 5, 1L, "x", null, "I"));
    database.transaction(() -> insert("a", 1, 10, 1L, "x", null, "I"));
    assertViewMatchesQuery("GSums");
    database.transaction(() -> insert("a", 1, -10, 1L, "x", null, "I"));
    assertViewMatchesQuery("GSums");
    assertThat(view.groupedRuntime().groups()).isNull();
  }

  /**
   * The pending delta lives in memory: a commit whose delta was not applied when the process died is missing from a view persisted
   * VALID. The open after the crash rebuilds the view from its source, without a manual REFRESH, and deltas apply again after.
   */
  @Test
  void aCommitWhoseDeltaDiedWithTheProcessReachesTheViewAfterTheReopen() {
    createSource();
    database.transaction(() -> {
      for (int i = 0; i < 50; i++)
        insert(CATS[i % 4], i % 3, i, (long) i, "n" + i, i % 3, "I");
    });
    createView("GSums", G_SUMS);
    database.transaction(() -> insert("a", 0, 1, 1L, "x", 1, "I"));
    final MaterializedViewImpl view = (MaterializedViewImpl) database.getSchema().getMaterializedView("GSums");

    // Own the refresh, as a pass still running would: the commit below only leaves its delta pending, which the crash takes down
    assertThat(view.tryBeginRefresh()).isTrue();
    database.transaction(() -> {
      insert("late", 1, 40, 4L, "l", 1, "I");
      database.command("sql", "UPDATE I SET cat = 'b' WHERE cat = 'a'");
    });
    assertThat(viewRows("GSums")).as("the delta was not applied").isNotEqualTo(queryRows(G_SUMS));

    ((DatabaseInternal) database).kill();
    database.close();
    database = factory.open();

    Awaitility.await("the open rebuilds the view").atMost(30, TimeUnit.SECONDS).pollInterval(50, TimeUnit.MILLISECONDS)
        .untilAsserted(() -> {
          assertThat(database.getSchema().getMaterializedView("GSums").getStatus()).isEqualTo(MaterializedViewStatus.VALID.name());
          assertViewMatchesQuery("GSums");
        });

    final long scans = scans();
    database.transaction(() -> insert("later", 2, 9, 9L, "m", 2, "I"));
    database.transaction(() -> insert("later", 2, 9, 9L, "m", 2, "I"));
    assertViewMatchesQuery("GSums");
    assertThat(scans() - scans).as("after the recovery, the commits apply as deltas").isLessThanOrEqualTo(1);
  }

  /** The state lives in memory: a reopen rebuilds it, and the commits after the reopen are applied to the persisted rows. */
  @Test
  void viewSurvivesReopenAndKeepsApplyingDeltas() {
    createSource();
    createAllViews();
    final Random random = new Random(7);
    for (int i = 0; i < 40; i++)
      randomTransaction(random);
    assertAllViewsMatch();

    reopenDatabase();
    assertAllViewsMatch();
    for (final String name : VIEWS.keySet())
      assertThat(((MaterializedViewImpl) database.getSchema().getMaterializedView(name)).isGroupedDelta()).isTrue();

    for (int i = 0; i < 40; i++) {
      randomTransaction(random);
      assertAllViewsMatch();
    }
    reopenDatabase();
    assertAllViewsMatch();
  }

  /**
   * The views without {@code min}/{@code max} never lose an extreme: after the rebuild of their first pass, every random transaction
   * is applied as a delta, and no further pass reads the source.
   */
  @Test
  void randomTransactionsOnCountsAndSumsAreAllAppliedAsDeltas() {
    createSource();
    final Random random = new Random(1193);
    database.transaction(() -> {
      for (int i = 0; i < 60; i++)
        insertRandom(random);
    });
    final List<String> views = List.of("GSums", "GLongs", "GLoose");
    for (final String name : views)
      createView(name, VIEWS.get(name));
    database.transaction(() -> insertRandom(random));
    final long scansAfterFirstPass = scans();

    for (int i = 0; i < 300; i++) {
      randomTransaction(random);
      for (final String name : views)
        assertViewMatchesQuery(name);
    }
    assertThat(scans()).as("no rebuild after the first pass").isEqualTo(scansAfterFirstPass);
  }

  /**
   * The correctness gate: random transactions of inserts, updates and deletes (group changes, nulls, records leaving and entering the
   * WHERE, deletes of whole groups, statements that fail and are taken back, rollbacks), and after each one every view equals its
   * defining query.
   */
  @Test
  void randomTransactionsKeepEveryViewEqualToItsQuery() {
    createSource();
    final Random random = new Random(11937);
    database.transaction(() -> {
      for (int i = 0; i < 60; i++)
        insertRandom(random);
    });
    createAllViews();
    for (final String name : VIEWS.keySet())
      assertThat(((MaterializedViewImpl) database.getSchema().getMaterializedView(name)).isGroupedDelta()).as(name).isTrue();

    for (int i = 0; i < 500; i++) {
      randomTransaction(random);
      assertAllViewsMatch();
      if (i == 250)
        reopenDatabase();
    }

    for (final String name : List.of("GSums", "GLongs", "GLoose")) {
      final MaterializedViewImpl view = (MaterializedViewImpl) database.getSchema().getMaterializedView(name);
      assertThat(view.groupedRuntime()).as(name).isNotNull();
      assertThat(view.groupedRuntime().groups()).as(name + " stays on the delta path").isNotNull();
    }
  }

  /**
   * Writers commit concurrently while another thread asks for full refreshes: the rebuild passes race the commits, and the view must
   * still end equal to its query.
   */
  @Test
  void concurrentWritersAndRebuildsConverge() throws Exception {
    createSource();
    database.transaction(() -> {
      for (int i = 0; i < 200; i++)
        insertRandom(new Random(i));
    });
    createAllViews();

    final AtomicBoolean stop = new AtomicBoolean();
    final List<Throwable> failures = new CopyOnWriteArrayList<>();
    final List<Thread> threads = new ArrayList<>();
    for (int t = 0; t < 4; t++) {
      final Random random = new Random(100 + t);
      threads.add(new Thread(() -> {
        try {
          for (int i = 0; i < 150; i++)
            try {
              database.transaction(() -> randomOperations(random, 1 + random.nextInt(4)), false, 50);
            } catch (final DuplicatedKeyException | RecordNotFoundException e) {
              // rolled back: a unique key or a record another writer took
            }
        } catch (final Throwable e) {
          failures.add(e);
        }
      }));
    }
    final Thread refresher = new Thread(() -> {
      try {
        while (!stop.get()) {
          for (final String name : VIEWS.keySet())
            database.getSchema().getMaterializedView(name).refresh();
          Thread.sleep(5);
        }
      } catch (final Throwable e) {
        failures.add(e);
      }
    });
    refresher.start();
    for (final Thread thread : threads)
      thread.start();
    for (final Thread thread : threads)
      thread.join(TimeUnit.MINUTES.toMillis(5));
    stop.set(true);
    refresher.join(TimeUnit.MINUTES.toMillis(1));
    assertThat(failures).isEmpty();

    // one more commit, so every view makes a pass after the last of them
    database.transaction(() -> insert("a", 1, 1, 1L, "z", 1, "I"));
    Awaitility.await("every view ends equal to its query").atMost(60, TimeUnit.SECONDS).untilAsserted(this::assertAllViewsMatch);
  }

  /**
   * Commits land while a rebuild pass is halfway through its scan: on records the scan has counted, on records it has not reached,
   * twice on one record, and new records. The scan cannot tell which version of each it read; the rebuild must still end equal to
   * the query, with no further pass to repair it.
   */
  @Test
  void commitsDuringARebuildScanAreCorrectedFor() throws Exception {
    createSource();
    database.transaction(() -> {
      for (int i = 0; i < 300; i++)
        insert(CATS[i % 4], i % 3, i % 40, (long) i, "n" + i, i % 3, "I");
    });
    createAllViews();
    database.transaction(() -> insert("a", 0, 1, 1L, "x", 1, "I"));
    assertAllViewsMatch();

    for (final String name : VIEWS.keySet()) {
      final List<RID> seen = new CopyOnWriteArrayList<>();
      final CountDownLatch reached = new CountDownLatch(1);
      final CountDownLatch release = new CountDownLatch(1);
      final Thread rebuild = new Thread(() -> database.getSchema().getMaterializedView(name).refresh());
      MaterializedViewGroupedRefresher.scanObserver = rid -> {
        if (Thread.currentThread() != rebuild)
          return;
        seen.add(rid);
        if (seen.size() == 150) {
          reached.countDown();
          await(release);
        }
      };
      try {
        rebuild.start();
        assertThat(reached.await(30, TimeUnit.SECONDS)).as("the rebuild of %s is halfway through its scan", name).isTrue();

        final List<RID> notSeen = new ArrayList<>();
        try (final ResultSet rs = database.query("sql", "SELECT @rid AS r FROM I")) {
          while (rs.hasNext()) {
            final RID rid = rs.next().getProperty("r");
            if (!seen.contains(rid))
              notSeen.add(rid);
          }
        }
        assertThat(notSeen).hasSizeGreaterThan(10);
        database.transaction(() -> {
          ((Document) database.lookupByRID(seen.get(10), true)).modify().set("cat", "moved").set("v", 33).save();
          ((Document) database.lookupByRID(notSeen.get(3), true)).modify().set("cat", "b").set("v", -5).save();
        });
        database.transaction(() -> {
          database.lookupByRID(seen.get(20), true).delete();
          database.lookupByRID(notSeen.get(5), true).delete();
        });
        database.transaction(() -> {
          for (int i = 0; i < 3; i++)
            insert("new", i, 100 + i, 7L, "z", null, i == 0 ? "J" : "I");
        });
        database.transaction(() -> ((Document) database.lookupByRID(seen.get(10), true)).modify().set("cat", "a").set("v", -15)
            .save());
        database.transaction(() -> ((Document) database.lookupByRID(notSeen.get(3), true)).modify().set("v", 39).save());
      } finally {
        release.countDown();
        rebuild.join(TimeUnit.SECONDS.toMillis(60));
        MaterializedViewGroupedRefresher.scanObserver = null;
      }
      assertAllViewsMatch();
      assertThat(((MaterializedViewImpl) database.getSchema().getMaterializedView(name)).groupedRuntime().groups())
          .as(name).isNotNull();
    }
  }

  /**
   * A transaction that reached its commit point and has not delivered its delta yet when a rebuild begins: the rebuild takes it over,
   * and its delta is not applied on top. The transaction delivers once its pages are published, while it still holds its locks
   * (issue #12720): the rebuild begins in between, with the pages published.
   */
  @Test
  void aTransactionInFlightWhenARebuildBeginsIsTakenOver() throws Exception {
    createSource();
    database.transaction(() -> {
      for (int i = 0; i < 100; i++)
        insert(CATS[i % 4], i % 3, i % 40, (long) i, "n" + i, i % 3, "I");
    });
    createAllViews();
    database.transaction(() -> insert("a", 0, 1, 1L, "x", 1, "I"));

    final RID moved;
    try (final ResultSet rs = database.query("sql", "SELECT @rid AS r FROM I WHERE cat = 'b' LIMIT 1")) {
      moved = rs.next().getProperty("r");
    }
    final CountDownLatch scanning = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final List<Thread> rebuilds = new CopyOnWriteArrayList<>();
    MaterializedViewGroupedRefresher.scanObserver = rid -> {
      if (rebuilds.contains(Thread.currentThread())) {
        scanning.countDown();
        await(release);
      }
    };
    try {
      database.transaction(() -> {
        // registered before the first change, so it is told of the publication before the view's own callback: the transaction has
        // published its pages and has not delivered its delta
        ((DatabaseInternal) database).getTransaction().addAfterCommitCallback(new OrderedAfterCommitCallback() {
          @Override
          public void onCommitPoint() {
          }

          @Override
          public void onPublished() {
            final Thread rebuild = new Thread(() -> database.getSchema().getMaterializedView("GSums").refresh());
            rebuilds.add(rebuild);
            rebuild.start();
            await(scanning);
          }

          @Override
          public void onAbandoned() {
          }

          @Override
          public void run() {
          }
        });
        ((Document) database.lookupByRID(moved, true)).modify().set("cat", "a").set("v", 25).save();
        insert("c", 1, 3, 3L, "y", 2, "I");
        database.command("sql", "DELETE FROM I WHERE cat = 'd' LIMIT 2");
      });
    } finally {
      release.countDown();
      for (final Thread rebuild : rebuilds)
        rebuild.join(TimeUnit.SECONDS.toMillis(60));
      MaterializedViewGroupedRefresher.scanObserver = null;
    }
    assertThat(rebuilds).hasSize(1);
    assertAllViewsMatch();
  }

  /**
   * A transaction has taken itself out of flight and has not handed its delta over when a rebuild begins: the rebuild's scan reads the
   * transaction (it is published), so its delta must not be applied on top of the state the rebuild builds. The delivery and the
   * hand-over are one step for the view: a rebuild that begins meanwhile waits for it, and then drops what was handed over.
   */
  @Test
  void aRebuildBeginningWhileATransactionDeliversItsDeltaDoesNotCountItTwice() throws Exception {
    createSource();
    database.transaction(() -> {
      for (int i = 0; i < 50; i++)
        insert(CATS[i % 4], i % 3, i % 40, (long) i, "n" + i, i % 3, "I");
    });
    createView("GSums", G_SUMS);
    database.transaction(() -> insert("a", 0, 1, 1L, "x", 1, "I"));
    assertViewMatchesQuery("GSums");

    final AtomicBoolean committing = new AtomicBoolean();
    final CountDownLatch delivering = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final Thread committer = new Thread(() -> {
      committing.set(true);
      database.transaction(() -> insert("a", 0, 5, 5L, "y", 1, "I"));
    });
    final Thread rebuilder = new Thread(() -> database.getSchema().getMaterializedView("GSums").refresh());
    MaterializedViewGroupedRefresher.deliveryObserver = () -> {
      if (Thread.currentThread() == committer) {
        delivering.countDown();
        await(release);
      }
    };
    try {
      committer.start();
      assertThat(delivering.await(30, TimeUnit.SECONDS)).as("the commit is delivering its delta").isTrue();
      rebuilder.start();
      // either the rebuild is done (the view let it run past a delivery in progress), or it waits for the delivery
      Awaitility.await("the rebuild ran or waits").atMost(30, TimeUnit.SECONDS).pollInterval(5, TimeUnit.MILLISECONDS)
          .until(() -> !rebuilder.isAlive() || rebuilder.getState() == Thread.State.BLOCKED);
    } finally {
      release.countDown();
      committer.join(TimeUnit.SECONDS.toMillis(60));
      rebuilder.join(TimeUnit.SECONDS.toMillis(60));
      MaterializedViewGroupedRefresher.deliveryObserver = null;
    }
    assertThat(committing.get()).isTrue();
    assertViewMatchesQuery("GSums");
    // and a commit after it still applies as a delta on the rebuilt state. The rebuild may have left a further pass owed, which its
    // owner hands to the scheduler thread (MaterializedViewRefresher.refreshAfterCommit, issue #11464); while that thread owns the
    // refresh a commit only asks it for one more pass and returns before it is made. So the test waits for the ownership to be
    // given back, takes it and releases it at once (nothing else writes, so no request can be pending), and the commit below then
    // makes its own pass before it returns: the view is compared with its query synchronously, as a pass of this commit
    final MaterializedViewImpl view = (MaterializedViewImpl) database.getSchema().getMaterializedView("GSums");
    Awaitility.await("the pass the rebuild left owed is made").atMost(30, TimeUnit.SECONDS).pollInterval(5, TimeUnit.MILLISECONDS)
        .until(view::tryBeginRefresh);
    assertThat(view.finishRefreshPassAndCheckPending()).as("no pass was asked while the test held the refresh").isFalse();
    database.transaction(() -> insert("b", 1, 9, 9L, "z", 1, "I"));
    assertViewMatchesQuery("GSums");
  }

  /**
   * Issue #12720: the after-commit callbacks of a transaction can run long after its pages are published and its locks released
   * (another view's refresh queued before this view's callback, a starved thread). A later transaction changes the same record again
   * meanwhile, hands its delta over first, and its pass rebuilds the view (a group lost its {@code max}). The rebuild must count the
   * record as the later transaction left it, not take the after-image of the earlier one, still waiting to run its callbacks, for
   * the newest state of the record.
   */
  @Test
  void aRebuildCountsTheNewestStateOfARecordChangedAgainWhileAnEarlierCommitWaitsToRunItsCallbacks() throws Exception {
    createSource();
    database.transaction(() -> {
      for (int i = 0; i < 60; i++)
        insert(CATS[i % 4], i % 3, i % 40, (long) i, "n" + i, i % 3, "I");
      // the max of (a, 0) and of (b, 0)
      insert("a", 0, 1000, 1L, "x", 1, "I");
      insert("b", 0, 900, 1L, "y", 1, "I");
    });
    createView("GExtreme", G_EXTREME);
    database.transaction(() -> insert("c", 1, 1, 1L, "x", 1, "I"));
    assertViewMatchesQuery("GExtreme");
    final RID changedTwice = ridOfValue(1000);
    final RID lowered = ridOfValue(900);

    final CountDownLatch committed = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final Thread earlier = new Thread(() -> database.transaction(() -> {
      // registered before the first change, so it runs before the view's own callback: it holds the transaction there, committed
      // and with its locks released, as a long refresh of another view queued before this one does
      ((DatabaseInternal) database).getTransaction().addAfterCommitCallback(() -> {
        committed.countDown();
        await(release);
      });
      ((Document) database.lookupByRID(changedTwice, true)).modify().set("v", 1001).save();
    }));
    try {
      earlier.start();
      assertThat(committed.await(30, TimeUnit.SECONDS)).as("the earlier transaction committed").isTrue();
      // the same record again, and the max of (b, 0) goes down: the pass of this commit rebuilds the view
      database.transaction(() -> {
        ((Document) database.lookupByRID(changedTwice, true)).modify().set("v", 1002).save();
        ((Document) database.lookupByRID(lowered, true)).modify().set("v", 899).save();
      });
      assertViewMatchesQuery("GExtreme");
    } finally {
      release.countDown();
      earlier.join(TimeUnit.SECONDS.toMillis(60));
    }
    assertViewMatchesQuery("GExtreme");
    // and a commit after it still applies as a delta on the rebuilt state
    database.transaction(() -> ((Document) database.lookupByRID(changedTwice, true)).modify().set("v", 1003).save());
    assertViewMatchesQuery("GExtreme");
  }

  /** A WHERE that follows a link reads a record that is not a source record: nothing refreshes the view when it changes. */
  @Test
  void aWhereThatFollowsALinkKeepsTheFullPassSoTheNextCommitHealsTheView() {
    database.transaction(() -> {
      database.getSchema().createDocumentType("Owner").createProperty("active", Type.BOOLEAN);
      final DocumentType item = database.getSchema().createDocumentType("Item2");
      item.createProperty("owner", Type.LINK, "Owner");
      item.createProperty("cat", Type.STRING);
    });
    final RID[] owner = new RID[1];
    final List<RID> items = new ArrayList<>();
    database.transaction(() -> {
      owner[0] = database.newDocument("Owner").set("active", true).save().getIdentity();
      for (int i = 0; i < 4; i++)
        items.add(database.newDocument("Item2").set("owner", owner[0]).set("cat", "a").save().getIdentity());
    });
    final String query = "SELECT cat, count(*) AS n FROM Item2 WHERE owner.active = true GROUP BY cat";
    final MaterializedViewImpl view = createView("OView", query);
    assertThat(view.isGroupedDelta()).as("the WHERE reads another record").isFalse();

    database.transaction(() -> database.newDocument("Item2").set("owner", owner[0]).set("cat", "a").save());
    assertThat(viewRows("OView")).containsExactlyInAnyOrderElementsOf(queryRows(query));

    // the linked record changes: no source record did, so the view is stale until a source record changes
    database.transaction(() -> ((Document) database.lookupByRID(owner[0], true)).modify().set("active", false).save());
    database.transaction(() -> database.lookupByRID(items.getFirst(), true).delete());
    assertThat(viewRows("OView")).containsExactlyInAnyOrderElementsOf(queryRows(query));
    assertThat(viewRows("OView")).isEmpty();
  }

  /** The state of a view is held in memory: past the groups it may hold, the view takes the full pass, as outside the exact domain. */
  @Test
  void aViewWithMoreGroupsThanItsStateMayHoldKeepsTheFullPass() {
    createSource();
    database.transaction(() -> {
      for (int i = 0; i < 40; i++)
        insert("c" + i, i % 3, i, (long) i, "n" + i, i % 3, "I");
    });
    MaterializedViewGroupedState.maxGroupsOverride = 10;
    try {
      final MaterializedViewImpl view = createView("GSums", G_SUMS);
      database.transaction(() -> insert("a", 0, 1, 1L, "x", 1, "I"));
      assertViewMatchesQuery("GSums");
      assertThat(view.groupedRuntime()).isNotNull();
      assertThat(view.groupedRuntime().groups()).as("40 groups, past the cap of 10: nothing is held").isNull();
      database.transaction(() -> insert("b", 1, 2, 2L, "y", 1, "I"));
      assertViewMatchesQuery("GSums");
      database.transaction(() -> database.command("sql", "DELETE FROM I WHERE cat LIKE 'c%'"));
      assertViewMatchesQuery("GSums");
    } finally {
      MaterializedViewGroupedState.maxGroupsOverride = 0;
    }
  }

  /** A state that grows past the cap by deltas is dropped, and the view is still equal to its query. */
  @Test
  void aStateThatGrowsPastItsCapByDeltasIsDropped() {
    createSource();
    database.transaction(() -> {
      for (int i = 0; i < 5; i++)
        insert("c" + i, i % 3, i, (long) i, "n" + i, i % 3, "I");
    });
    MaterializedViewGroupedState.maxGroupsOverride = 10;
    try {
      final MaterializedViewImpl view = createView("GSums", G_SUMS);
      database.transaction(() -> insert("a", 0, 1, 1L, "x", 1, "I"));
      assertThat(view.groupedRuntime().groups()).as("6 groups, under the cap").isNotNull();
      for (int i = 0; i < 8; i++) {
        final int group = i;
        database.transaction(() -> insert("g" + group, 0, group, 1L, "x", 1, "I"));
        assertViewMatchesQuery("GSums");
      }
      assertThat(view.groupedRuntime().groups()).as("14 groups, past the cap of 10").isNull();
    } finally {
      MaterializedViewGroupedState.maxGroupsOverride = 0;
    }
  }

  /** A view over a vertex type: the edges created in the same transactions rewrite the vertices without changing what the view reads. */
  @Test
  void aViewOverAVertexTypeStaysEqualWhenEdgesAreCreatedInTheSameTransactions() {
    database.transaction(() -> {
      final DocumentType person = database.getSchema().createVertexType("Person");
      person.createProperty("city", Type.STRING);
      person.createProperty("age", Type.INTEGER);
      database.getSchema().createEdgeType("Knows");
    });
    final Random random = new Random(937);
    final List<RID> people = new ArrayList<>();
    database.transaction(() -> {
      for (int i = 0; i < 30; i++)
        people.add(newPerson(random).getIdentity());
    });
    final String query = "SELECT city, count(*) AS n, sum(age) AS s, min(age) AS lo FROM Person GROUP BY city";
    final MaterializedViewImpl view = createView("PeopleByCity", query);
    assertThat(view.isGroupedDelta()).isTrue();
    database.transaction(() -> people.add(newPerson(random).getIdentity()));

    for (int round = 0; round < 80; round++) {
      database.transaction(() -> {
        for (int op = 0; op < 1 + random.nextInt(5); op++)
          switch (random.nextInt(5)) {
          case 0 -> people.add(newPerson(random).getIdentity());
          case 1, 2 -> {
            final MutableVertex from = person(people, random);
            final MutableVertex to = person(people, random);
            if (from != null && to != null)
              from.newEdge("Knows", to);
          }
          case 3 -> {
            final MutableVertex vertex = person(people, random);
            if (vertex != null)
              vertex.set("city", "city" + random.nextInt(4)).set("age", random.nextInt(60)).save();
          }
          default -> {
            final MutableVertex vertex = person(people, random);
            if (vertex != null) {
              people.remove(vertex.getIdentity());
              vertex.delete();
            }
          }
          }
      });
      assertThat(viewRows("PeopleByCity")).as("round " + round).containsExactlyInAnyOrderElementsOf(queryRows(query));
    }
    assertThat(view.groupedRuntime().groups()).as("every commit was a delta").isNotNull();
  }

  /** A node of an HA cluster does not apply deltas: the delta of a commit lives in the memory of the node that made it. */
  @Test
  void aViewOnAReplicatedNodeKeepsTheFullPass() {
    createSource();
    database.transaction(() -> {
      for (int i = 0; i < 30; i++)
        insert(CATS[i % 4], i % 3, i, (long) i, "n" + i, i % 3, "I");
    });
    createView("GSums", G_SUMS);
    factory.setReplicatedNode(true);
    try {
      reopenDatabase();
      final MaterializedViewImpl view = (MaterializedViewImpl) database.getSchema().getMaterializedView("GSums");
      assertThat(view.isGroupedDelta()).isFalse();
      assertThat(view.tracksPendingDelta()).isFalse();
      for (int i = 0; i < 5; i++)
        database.transaction(() -> insert("a", 1, 7, 7L, "r", 1, "I"));
      assertViewMatchesQuery("GSums");
      assertThat(view.groupedRuntime()).as("no state is built on a replicated node").isNull();
    } finally {
      factory.setReplicatedNode(false);
    }
  }

  private MutableVertex newPerson(final Random random) {
    return database.newVertex("Person").set("city", "city" + random.nextInt(4)).set("age", random.nextInt(60)).save();
  }

  /** A random person, or null when it is gone. */
  private MutableVertex person(final List<RID> people, final Random random) {
    if (people.isEmpty())
      return null;
    return database.lookupByRID(people.get(random.nextInt(people.size())), true).asVertex().modify();
  }

  /** The source record holding the value {@code v}, unique in the tests that use it. */
  private RID ridOfValue(final int v) {
    try (final ResultSet rs = database.query("sql", "SELECT @rid AS r FROM I WHERE v = ?", v)) {
      return rs.next().getProperty("r");
    }
  }

  private static void await(final CountDownLatch latch) {
    try {
      latch.await(30, TimeUnit.SECONDS);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private void randomTransaction(final Random random) {
    final boolean rollback = random.nextInt(10) == 0;
    try {
      database.begin();
      randomOperations(random, 1 + random.nextInt(6));
      if (rollback)
        database.rollback();
      else
        database.commit();
    } catch (final RuntimeException e) {
      // a unique key violated at the commit, or a statement that could not be taken back refusing it: the transaction is gone
      if (database.isTransactionActive())
        database.rollback();
    }
  }

  private void randomOperations(final Random random, final int count) {
    for (int op = 0; op < count; op++) {
      switch (random.nextInt(12)) {
      case 0, 1, 2 -> insertRandom(random);
      case 3, 4 -> {
        final Document found = randomRecord(random);
        if (found != null) {
          final MutableDocument doc = found.modify();
          randomize(random, doc);
          doc.save();
        }
      }
      case 5 -> {
        final Document found = randomRecord(random);
        if (found != null)
          found.delete();
      }
      case 6 -> database.command("sql", "UPDATE I SET cat = ?, v = ? WHERE sub = ? AND v < ?", randomCat(random), randomInt(random),
          random.nextInt(3), random.nextInt(40) - 20);
      case 7 -> database.command("sql", "DELETE FROM I WHERE cat = ? AND sub = ?", randomCat(random), random.nextInt(3));
      case 8 -> {
        // a statement that fails part way, after it updated a record: it is taken back, the transaction goes on
        try {
          database.command("sql", "UPDATE I SET v = v + 1, uid = 'duplicate' WHERE cat = ?", randomCat(random));
        } catch (final DuplicatedKeyException e) {
          // expected when it matched two records or more
        }
      }
      case 9 -> {
        // the same record changed twice in one transaction, and created then deleted in it
        final MutableDocument doc = insertRandom(random);
        randomize(random, doc);
        doc.save();
        if (random.nextBoolean())
          doc.delete();
      }
      case 10 -> database.command("sql", "UPDATE I SET k = ? WHERE sub = ?", random.nextBoolean() ? null : random.nextInt(3),
          random.nextInt(3));
      default -> {
        final Document found = randomRecord(random);
        if (found != null) {
          // a record whose group changes and changes back
          final MutableDocument doc = found.modify();
          final Object cat = doc.get("cat");
          doc.set("cat", "moved").save();
          doc.set("cat", cat).save();
        }
      }
      }
    }
  }

  private MutableDocument insertRandom(final Random random) {
    final MutableDocument doc = database.newDocument(random.nextInt(4) == 0 ? "J" : "I");
    doc.set("uid", "u" + uids.incrementAndGet());
    randomize(random, doc);
    return doc.save();
  }

  private void randomize(final Random random, final MutableDocument doc) {
    doc.set("cat", randomCat(random));
    doc.set("sub", random.nextInt(3));
    doc.set("v", random.nextInt(8) == 0 ? null : randomInt(random));
    doc.set("w", random.nextInt(8) == 0 ? null : (long) (random.nextInt(2000) - 1000) * 1_000_000_000L);
    doc.set("name", random.nextInt(8) == 0 ? null : "n" + random.nextInt(30));
    doc.set("k", random.nextInt(5) == 0 ? null : random.nextInt(3));
  }

  private static String randomCat(final Random random) {
    return CATS[random.nextInt(CATS.length)];
  }

  private static int randomInt(final Random random) {
    return random.nextInt(100) - 50;
  }

  /** A random record of the source, or null when there is none or another writer deleted it meanwhile. */
  private Document randomRecord(final Random random) {
    final long count = database.countType("I", true);
    if (count == 0)
      return null;
    final long skip = random.nextLong(count);
    final RID rid;
    try (final ResultSet rs = database.query("sql", "SELECT @rid AS r FROM I SKIP " + skip + " LIMIT 1")) {
      if (!rs.hasNext())
        return null;
      rid = rs.next().getProperty("r");
    }
    try {
      return (Document) database.lookupByRID(rid, true);
    } catch (final RecordNotFoundException e) {
      return null;
    }
  }

  private void insert(final String cat, final Integer sub, final Integer v, final Long w, final String name, final Integer k,
      final String type) {
    final MutableDocument doc = database.newDocument(type);
    doc.set("uid", "u" + uids.incrementAndGet()).set("cat", cat).set("sub", sub).set("v", v).set("w", w).set("name", name)
        .set("k", k);
    doc.save();
  }

  private void createSource() {
    database.transaction(() -> {
      final DocumentType type = database.getSchema().createDocumentType("I");
      type.createProperty("uid", Type.STRING);
      type.createProperty("cat", Type.STRING);
      type.createProperty("sub", Type.INTEGER);
      type.createProperty("v", Type.INTEGER);
      type.createProperty("w", Type.LONG);
      type.createProperty("name", Type.STRING);
      // k is schemaless
      type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "uid");
      database.getSchema().buildDocumentType().withName("J").withSuperType("I").create();
    });
  }

  private void createAllViews() {
    for (final Map.Entry<String, String> view : VIEWS.entrySet())
      createView(view.getKey(), view.getValue());
  }

  private MaterializedViewImpl createView(final String name, final String query) {
    database.transaction(() -> database.getSchema().buildMaterializedView().withName(name).withQuery(query)
        .withRefreshMode(MaterializedViewRefreshMode.INCREMENTAL).create());
    return (MaterializedViewImpl) database.getSchema().getMaterializedView(name);
  }

  private void assertAllViewsMatch() {
    for (final String name : VIEWS.keySet())
      if (database.getSchema().existsMaterializedView(name))
        assertViewMatchesQuery(name);
  }

  private void assertViewMatchesQuery(final String name) {
    assertThat(viewRows(name)).as(name).containsExactlyInAnyOrderElementsOf(queryRows(VIEWS.get(name)));
  }

  private long scans() {
    return ((Number) database.getStats().get("scanType")).longValue();
  }

  private List<Map<String, Object>> viewRows(final String name) {
    return rows("SELECT FROM " + name);
  }

  private List<Map<String, Object>> queryRows(final String query) {
    return rows(query);
  }

  private List<Map<String, Object>> rows(final String query) {
    final List<Map<String, Object>> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final Map<String, Object> values = new HashMap<>();
        for (final String property : row.getPropertyNames())
          if (!property.startsWith("@"))
            values.put(property, row.getProperty(property));
        rows.add(values);
      }
    }
    return rows;
  }
}
