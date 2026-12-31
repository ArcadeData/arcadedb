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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A transaction that changed a source record before a materialized view became REFRESH INCREMENTAL, and commits after it did, must
 * reach the view (issue #15582). The view hears of a change through the listeners on its source types, which fire when the record
 * is saved: a save made before they were registered left the transaction with nothing to hand the view at its commit, and the full
 * pass of the DDL could not see the uncommitted change either. The view then said VALID without it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class MaterializedViewTransactionAcrossIncrementalSwitchTest extends TestHelper {

  private enum Shape {
    /** Rows map 1:1 to source records: maintained by a delta of source RIDs (issue #11475). */
    PER_RECORD("SELECT name, age, cat FROM Person WHERE age >= 18"),
    /** Maintained by the delta of each commit on the groups (issue #11937). */
    GROUPED("SELECT cat, count(*) AS n, sum(age) AS s FROM Person GROUP BY cat"),
    /** Rewritten as a whole after every commit. */
    FULL("SELECT name, age, cat FROM Person ORDER BY name");

    final String query;

    Shape(final String query) {
      this.query = query;
    }
  }

  private enum Switch {CREATE, ALTER_FROM_MANUAL, ALTER_FROM_PERIODIC}

  private enum Change {
    INSERT("INSERT INTO Person SET name = 'new', age = 33, cat = 'c1'"),
    UPDATE("UPDATE Person SET age = 77, cat = 'c2' WHERE name = 'p3'"),
    DELETE("DELETE FROM Person WHERE name = 'p12'");

    final String sql;

    Change(final String sql) {
      this.sql = sql;
    }
  }

  static Stream<Arguments> cases() {
    final List<Arguments> cases = new ArrayList<>();
    for (final Shape shape : Shape.values())
      for (final Switch ddl : Switch.values())
        for (final Change change : Change.values())
          cases.add(Arguments.of(shape, ddl, change));
    return cases.stream();
  }

  @ParameterizedTest(name = "{0} view, {1}, {2}")
  @MethodSource("cases")
  void aChangeSavedBeforeTheSwitchAndCommittedAfterItReachesTheView(final Shape shape, final Switch ddl, final Change change)
      throws Exception {
    createPersons();
    if (ddl != Switch.CREATE)
      createView(shape, ddl == Switch.ALTER_FROM_MANUAL ? MaterializedViewRefreshMode.MANUAL : MaterializedViewRefreshMode.PERIODIC);

    commitAcross(() -> database.command("sql", change.sql), () -> {
      if (ddl == Switch.CREATE)
        createView(shape, MaterializedViewRefreshMode.INCREMENTAL);
      else
        database.command("sql", "ALTER MATERIALIZED VIEW V REFRESH INCREMENTAL");
    });

    final MaterializedViewImpl view = view();
    assertThat(view.getRefreshMode()).isEqualTo(MaterializedViewRefreshMode.INCREMENTAL);
    if (shape == Shape.PER_RECORD)
      assertThat(view.isPerRecord()).isTrue();
    if (shape == Shape.GROUPED)
      assertThat(view.isGroupedDelta()).isTrue();

    assertThat(view.getStatus()).isEqualTo(MaterializedViewStatus.VALID.name());
    assertViewMatchesQuery(shape);

    // and the view keeps being maintained by each commit
    database.transaction(() -> database.command("sql", "UPDATE Person SET age = 55, cat = 'c0' WHERE name = 'p7'"));
    assertThat(view().getStatus()).isEqualTo(MaterializedViewStatus.VALID.name());
    assertViewMatchesQuery(shape);
  }

  /** A transaction that changed the source both before the switch and after it: both changes reach the view. */
  @Test
  void changesOnBothSidesOfTheSwitchReachTheView() throws Exception {
    createPersons();
    createView(Shape.GROUPED, MaterializedViewRefreshMode.MANUAL);

    final CountDownLatch saved = new CountDownLatch(1);
    final CountDownLatch switched = new CountDownLatch(1);
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread writer = new Thread(() -> {
      try {
        database.begin();
        database.command("sql", "UPDATE Person SET age = 70 WHERE name = 'p1'");
        saved.countDown();
        assertThat(switched.await(30, TimeUnit.SECONDS)).isTrue();
        database.command("sql", "UPDATE Person SET age = 71 WHERE name = 'p2'");
        database.command("sql", "INSERT INTO Person SET name = 'late', age = 20, cat = 'c9'");
        database.commit();
      } catch (final Throwable e) {
        failure.set(e);
        saved.countDown();
        if (database.isTransactionActive())
          database.rollback();
      }
    }, "mv-15582-writer");
    writer.start();
    assertThat(saved.await(30, TimeUnit.SECONDS)).isTrue();
    try {
      database.command("sql", "ALTER MATERIALIZED VIEW V REFRESH INCREMENTAL");
      // a pass builds the in-memory state of the grouped view, so the writer's commit is applied as a delta: a rebuild would read
      // everything committed and hide what its delta lacks
      database.command("sql", "REFRESH MATERIALIZED VIEW V");
      assertViewMatchesQuery(Shape.GROUPED);
    } finally {
      switched.countDown();
    }
    writer.join(60_000);
    assertThat(writer.isAlive()).isFalse();
    assertThat(failure.get()).isNull();

    assertThat(view().getStatus()).isEqualTo(MaterializedViewStatus.VALID.name());
    assertViewMatchesQuery(Shape.GROUPED);
  }

  /**
   * A transaction open across the switch that wrote nothing the view reads owes the view nothing: its commit makes no pass of it,
   * and neither does one that wrote to the source only after the switch, whose changes the listeners caught as they were made.
   */
  @Test
  void aTransactionThatWroteNoSourceBeforeTheSwitchOwesTheViewNothing() throws Exception {
    createPersons();
    database.transaction(() -> database.getSchema().createDocumentType("Other"));
    createView(Shape.FULL, MaterializedViewRefreshMode.MANUAL);

    commitAcross(() -> database.command("sql", "INSERT INTO Other SET x = 1"),
        () -> database.command("sql", "ALTER MATERIALIZED VIEW V REFRESH INCREMENTAL"));
    // The ALTER registers a new instance, whose counter starts at zero, and makes one full pass of it (#15043)
    assertThat(view().getRefreshCount()).as("the pass of the ALTER only: no source written, no pass at the commit").isEqualTo(1L);

    createView(Shape.PER_RECORD, MaterializedViewRefreshMode.MANUAL, "W");
    final CountDownLatch begun = new CountDownLatch(1);
    final CountDownLatch switched = new CountDownLatch(1);
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread writer = new Thread(() -> {
      try {
        database.begin();
        database.command("sql", "INSERT INTO Other SET x = 2");
        begun.countDown();
        assertThat(switched.await(30, TimeUnit.SECONDS)).isTrue();
        database.command("sql", "UPDATE Person SET age = 66 WHERE name = 'p5'");
        database.commit();
      } catch (final Throwable e) {
        failure.set(e);
        begun.countDown();
        if (database.isTransactionActive())
          database.rollback();
      }
    }, "mv-15582-writer");
    writer.start();
    assertThat(begun.await(30, TimeUnit.SECONDS)).isTrue();
    try {
      database.command("sql", "ALTER MATERIALIZED VIEW W REFRESH INCREMENTAL");
    } finally {
      switched.countDown();
    }
    writer.join(60_000);
    assertThat(writer.isAlive()).isFalse();
    assertThat(failure.get()).isNull();

    final MaterializedViewImpl w = (MaterializedViewImpl) database.getSchema().getMaterializedView("W");
    assertThat(w.getStatus()).isEqualTo(MaterializedViewStatus.VALID.name());
    assertThat(rows("SELECT name, age, cat FROM W")).containsExactlyInAnyOrderElementsOf(rows(Shape.PER_RECORD.query));
    assertThat(rows("SELECT name, age, cat FROM W")).contains("p5/66/c1");
  }

  // ---- helpers ----

  /**
   * Runs {@code beforeSwitch} in a transaction on another thread, then {@code ddl} on this thread while that transaction is open,
   * then commits it.
   */
  private void commitAcross(final Runnable beforeSwitch, final Runnable ddl) throws Exception {
    final CountDownLatch saved = new CountDownLatch(1);
    final CountDownLatch switched = new CountDownLatch(1);
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread writer = new Thread(() -> {
      try {
        database.begin();
        beforeSwitch.run();
        saved.countDown();
        assertThat(switched.await(30, TimeUnit.SECONDS)).isTrue();
        database.commit();
      } catch (final Throwable e) {
        failure.set(e);
        saved.countDown();
        if (database.isTransactionActive())
          database.rollback();
      }
    }, "mv-15582-writer");
    writer.start();
    assertThat(saved.await(30, TimeUnit.SECONDS)).isTrue();
    try {
      ddl.run();
    } finally {
      switched.countDown();
    }
    writer.join(60_000);
    assertThat(writer.isAlive()).isFalse();
    assertThat(failure.get()).isNull();
  }

  /** 20 persons, ages 10..29, in categories c0..c3. */
  private void createPersons() {
    database.transaction(() -> {
      final DocumentType type = database.getSchema().createDocumentType("Person");
      type.createProperty("name", Type.STRING);
      type.createProperty("age", Type.INTEGER);
      type.createProperty("cat", Type.STRING);
    });
    database.transaction(() -> {
      for (int i = 0; i < 20; i++)
        database.newDocument("Person").set("name", "p" + i).set("age", 10 + i).set("cat", "c" + (i % 4)).save();
    });
  }

  private void createView(final Shape shape, final MaterializedViewRefreshMode mode) {
    createView(shape, mode, "V");
  }

  private void createView(final Shape shape, final MaterializedViewRefreshMode mode, final String name) {
    database.getSchema().buildMaterializedView()
        .withName(name)
        .withQuery(shape.query)
        .withRefreshMode(mode)
        .withRefreshInterval(mode == MaterializedViewRefreshMode.PERIODIC ? TimeUnit.HOURS.toMillis(1) : 0)
        .create();
  }

  private MaterializedViewImpl view() {
    return (MaterializedViewImpl) database.getSchema().getMaterializedView("V");
  }

  private void assertViewMatchesQuery(final Shape shape) {
    if (shape == Shape.GROUPED)
      assertThat(rows("SELECT cat, n, s FROM V")).containsExactlyInAnyOrderElementsOf(rows(shape.query));
    else
      assertThat(rows("SELECT name, age, cat FROM V")).containsExactlyInAnyOrderElementsOf(rows(shape.query));
  }

  private List<String> rows(final String sql) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        if (row.hasProperty("n"))
          rows.add(row.getProperty("cat") + "/" + row.<Number>getProperty("n").longValue() + "/" + row.<Number>getProperty("s")
              .longValue());
        else
          rows.add(row.getProperty("name") + "/" + row.getProperty("age") + "/" + row.getProperty("cat"));
      }
    }
    return rows;
  }
}
