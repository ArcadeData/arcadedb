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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.event.AfterRecordUpdateListener;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that a plain {@code UPDATE ... SET prop = value} skips the write (and the resulting MVCC
 * version bump) when the value is unchanged, mirroring the OpenCypher MERGE ON MATCH SET behavior.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class UpdateSkipUnchangedTest extends TestHelper {

  @Override
  public void beginTest() {
    database.transaction(() -> {
      final DocumentType account = database.getSchema().createDocumentType("Account");
      account.createProperty("name", Type.STRING);
      account.createProperty("price", Type.DOUBLE);
      database.command("sql", "INSERT INTO Account SET name = 'ACME', branch = 'HQ', counter = 1, price = 1.0, ratio = 2.0");
    });
  }

  /** Re-asserting the same value must not lose data: the record keeps its values. */
  @Test
  void updateUnchangedValueKeepsValue() {
    database.transaction(() ->
        database.command("sql", "UPDATE Account SET name = 'ACME', branch = 'HQ' WHERE name = 'ACME'"));

    final ResultSet rs = database.query("sql", "SELECT name, branch FROM Account");
    final Result r = rs.next();
    assertThat(r.<String>getProperty("name")).isEqualTo("ACME");
    assertThat(r.<String>getProperty("branch")).isEqualTo("HQ");
  }

  /** The equality skip must not suppress genuine updates: a changed value is still written. */
  @Test
  void updateChangedValueStillWrites() {
    database.transaction(() ->
        database.command("sql", "UPDATE Account SET counter = 2 WHERE name = 'ACME'"));

    final ResultSet rs = database.query("sql", "SELECT counter FROM Account");
    assertThat(rs.next().<Number>getProperty("counter").intValue()).isEqualTo(2);
  }

  /**
   * The unchanged-skip must not be confused by a null value: setting a previously-absent property to null must make
   * it DEFINED (present with null), because getProperty() returns null for both absent and present-null. Otherwise
   * {@code SET x = null} on a record without x would be wrongly skipped, leaving x undefined.
   */
  @Test
  void updateSettingAbsentPropertyToNullMakesItDefined() {
    database.transaction(() ->
        database.command("sql", "UPDATE Account SET extra = null WHERE name = 'ACME'"));

    final ResultSet defined = database.query("sql", "SELECT FROM Account WHERE extra is defined");
    assertThat(defined.hasNext()).as("extra must be defined after SET extra = null").isTrue();
    defined.close();

    final ResultSet notDefined = database.query("sql", "SELECT FROM Account WHERE extra is not defined");
    assertThat(notDefined.hasNext()).as("extra must not be reported as not-defined").isFalse();
    notDefined.close();
  }

  /** A mix of unchanged and changed assignments still persists the changed one. */
  @Test
  void updateMixedChangedAndUnchangedWrites() {
    database.transaction(() ->
        database.command("sql", "UPDATE Account SET name = 'ACME', counter = 99 WHERE name = 'ACME'"));

    final ResultSet rs = database.query("sql", "SELECT name, counter FROM Account");
    final Result r = rs.next();
    assertThat(r.<String>getProperty("name")).isEqualTo("ACME");
    assertThat(r.<Number>getProperty("counter").intValue()).isEqualTo(99);
  }

  /**
   * Regression: re-asserting unchanged values in UPDATE ... SET must not bump the MVCC version, so two
   * concurrent UPDATEs of the same record commit without ConcurrentModificationException.
   */
  @Test
  void updateUnchangedValueDoesNotConflictConcurrently() throws Exception {
    final CyclicBarrier bothUpdated = new CyclicBarrier(2);
    final AtomicInteger conflicts = new AtomicInteger();
    final AtomicReference<Throwable> unexpected = new AtomicReference<>();

    final Runnable worker = () -> {
      try {
        database.begin();
        // Reads the shared record into this transaction; with the bug it also rewrites the
        // unchanged values, dirtying the record's page.
        database.command("sql", "UPDATE Account SET name = 'ACME', branch = 'HQ' WHERE name = 'ACME'");
        // Ensure both transactions have run the UPDATE before either commits, so a write by one
        // would invalidate the version the other read. Bounded wait so a worker that died before
        // reaching the barrier can't hang the other indefinitely.
        bothUpdated.await(15, TimeUnit.SECONDS);
        database.commit();
      } catch (final ConcurrentModificationException e) {
        conflicts.incrementAndGet();
        if (database.isTransactionActive())
          database.rollback();
      } catch (final Throwable t) {
        unexpected.compareAndSet(null, t);
        if (database.isTransactionActive())
          database.rollback();
      }
    };

    final Thread t1 = new Thread(worker);
    final Thread t2 = new Thread(worker);
    t1.start();
    t2.start();
    t1.join();
    t2.join();

    assertThat(unexpected.get()).isNull();
    assertThat(conflicts.get()).isZero();
  }

  /**
   * Issue #14808: an INTEGER and a FLOAT are two values (as in openCypher, #12981), so SET of the other numeric kind over an
   * undeclared property is a write, and the property takes the new kind: {@code counter = 1.0} over 1, {@code ratio = 2}
   * over 2.0.
   */
  @Test
  void updateToOtherNumericKindWritesUndeclaredProperty() {
    database.transaction(() ->
        database.command("sql", "UPDATE Account SET counter = 1.0, ratio = 2 WHERE name = 'ACME'"));

    final Result r = database.query("sql", "SELECT counter, ratio FROM Account").next();
    final Object counter = r.getProperty("counter");
    final Object ratio = r.getProperty("ratio");
    assertThat(counter instanceof Double || counter instanceof Float).as("counter is " + counter.getClass()).isTrue();
    assertThat(((Number) counter).doubleValue()).isEqualTo(1.0);
    assertThat(ratio).isInstanceOf(Integer.class).isEqualTo(2);
  }

  /**
   * Issue #14808: the kind rule must not turn the #4476 skip into a write where nothing changes. A declared property stores
   * the declared type whatever kind is supplied, so {@code price = 1} over a DOUBLE {@code price} of 1.0 is no write, and
   * neither is the same value of the same kind on an undeclared property.
   */
  @Test
  void updateToOtherNumericKindOfDeclaredTypeIsSkipped() {
    final AtomicInteger updates = new AtomicInteger();
    final AfterRecordUpdateListener listener = record -> updates.incrementAndGet();
    database.getSchema().getType("Account").getEvents().registerListener(listener);
    try {
      database.transaction(() ->
          database.command("sql", "UPDATE Account SET price = 1, counter = 1, ratio = 2.0 WHERE name = 'ACME'"));
      assertThat(updates.get()).as("no value changed: no write").isZero();

      database.transaction(() ->
          database.command("sql", "UPDATE Account SET ratio = 2 WHERE name = 'ACME'"));
      assertThat(updates.get()).as("a value of the other kind is written").isEqualTo(1);
    } finally {
      database.getSchema().getType("Account").getEvents().unregisterListener(listener);
    }

    assertThat(database.query("sql", "SELECT price FROM Account").next().<Object>getProperty("price"))
        .isInstanceOf(Double.class).isEqualTo(1.0);
  }

  /** The same number as another of FLOAT, DOUBLE and DECIMAL is a write on an undeclared property: they compare differently. */
  // Regression: #15826
  @Test
  void updateToAnotherFractionalClassWritesUndeclaredProperty() {
    final Object[] values = { 0.5f, 0.5d, new BigDecimal("0.5") };
    final String[] types = { "FLOAT", "DOUBLE", "DECIMAL" };
    for (final Object from : values)
      for (int i = 0; i < types.length; i++) {
        final String type = types[i];
        database.transaction(() -> database.command("sql", "UPDATE Account SET ratio = ?", from));
        database.transaction(() -> database.command("sql", "UPDATE Account SET ratio = ratio.convert('" + type + "')"));
        assertThat(database.query("sql", "SELECT ratio FROM Account").next().<Object>getProperty("ratio"))
            .as(from.getClass().getSimpleName() + " to " + type).isEqualTo(values[i]);
      }
  }

  /** Two decimals that round to the same double are two values: the second is written over the first. */
  // Regression: #15826
  @Test
  void updateToADecimalThatRoundsToTheSameDoubleIsWritten() {
    database.command("sql", "CREATE VERTEX TYPE Money");
    database.command("sql", "CREATE PROPERTY Money.amount DECIMAL");
    database.transaction(() -> database.command("sql", "INSERT INTO Money SET id = 1"));
    for (final String language : new String[] { "sql", "opencypher" }) {
      final BigDecimal first = new BigDecimal("12345678901234567890.01");
      final BigDecimal second = new BigDecimal("12345678901234567890.02");
      final String update = language.equals("sql") ?
          "UPDATE Money SET amount = :v" :
          "MERGE (n:Money {id: 1}) ON MATCH SET n.amount = $v";
      database.transaction(() -> database.command("sql", "UPDATE Money SET amount = ?", first));
      database.transaction(() -> database.command(language, update, Map.of("v", second)));
      assertThat(database.query("sql", "SELECT amount FROM Money").next().<Object>getProperty("amount")).as(language)
          .isEqualTo(second);
    }
  }
}
