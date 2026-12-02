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
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.RecordInternal;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The documentation gives an UPDATE trigger the record as it was before the update: {@code $oldRecord} in a SQL body, {@code oldRecord}
 * in a JavaScript body and the third argument of {@code JavaTrigger.execute()}, null for the other events. The adapter passed null
 * for every update, so {@code $oldRecord.name} was null and {@code oldRecord} was undefined.
 */
class UpdateTriggerOldRecordTest extends TestHelper {
  static final List<String> SEEN = Collections.synchronizedList(new ArrayList<>());

  public static class RecordingTrigger implements JavaTrigger {
    @Override
    public boolean execute(final Database database, final Record record, final Record oldRecord) {
      SEEN.add(((Document) record).getString("name") + "<-" + (oldRecord == null ? "null" : ((Document) oldRecord).getString("name")));
      return true;
    }
  }

  /** Updates the record of type Q from inside the trigger, outside any transaction of its own. */
  public static class UpdatingTrigger implements JavaTrigger {
    @Override
    public boolean execute(final Database database, final Record record, final Record oldRecord) {
      try (final ResultSet rs = database.query("sql", "SELECT FROM Q")) {
        rs.next().getElement().get().asDocument().modify().set("name", "q1").save();
      }
      return true;
    }
  }

  @BeforeEach
  void createSchema() {
    SEEN.clear();
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE DOCUMENT TYPE Audit");
    database.transaction(() -> database.command("sql", "INSERT INTO P SET name = 'a'"));
  }

  @Test
  void sqlTriggersSeeTheRecordBeforeTheUpdate() {
    database.command("sql", "CREATE TRIGGER tb BEFORE UPDATE ON TYPE P EXECUTE SQL "
        + "'INSERT INTO Audit SET k = \"before\", o = $oldRecord.name, n = $record.name'");
    database.command("sql", "CREATE TRIGGER ta AFTER UPDATE ON TYPE P EXECUTE SQL "
        + "'INSERT INTO Audit SET k = \"after\", o = $oldRecord.name, n = $record.name'");

    database.transaction(() -> database.command("sql", "UPDATE P SET name = 'b'"));

    assertThat(audit("SELECT o, n FROM Audit WHERE k = 'before'")).isEqualTo("a->b");
    assertThat(audit("SELECT o, n FROM Audit WHERE k = 'after'")).isEqualTo("a->b");
  }

  @Test
  void javaScriptTriggersSeeTheRecordBeforeTheUpdate() {
    database.command("sql", "CREATE TRIGGER tj AFTER UPDATE ON TYPE P EXECUTE JAVASCRIPT "
        + "'database.command(\"sql\", \"INSERT INTO Audit SET k = ?, o = ?, n = ?\", \"js\", oldRecord.get(\"name\"), record.get(\"name\"))'");

    database.transaction(() -> database.command("sql", "UPDATE P SET name = 'b'"));

    assertThat(audit("SELECT o, n FROM Audit WHERE k = 'js'")).isEqualTo("a->b");
  }

  @Test
  void javaTriggersGetTheRecordBeforeTheUpdateAsTheirThirdArgument() {
    database.command("sql", "CREATE TRIGGER tjava AFTER UPDATE ON TYPE P EXECUTE JAVA '" + RecordingTrigger.class.getName() + "'");

    database.transaction(() -> database.command("sql", "UPDATE P SET name = 'b'"));

    assertThat(SEEN).containsExactly("b<-a");
  }

  @Test
  void aRecordCreatedByTheSameTransactionIsSeenAsItWasBeforeTheUpdate() {
    database.command("sql", "CREATE TRIGGER tjava AFTER UPDATE ON TYPE P EXECUTE JAVA '" + RecordingTrigger.class.getName() + "'");

    database.transaction(() -> {
      database.command("sql", "INSERT INTO P SET name = 'x'");
      database.command("sql", "UPDATE P SET name = 'y' WHERE name = 'x'");
    });

    assertThat(SEEN).containsExactly("y<-x");
  }

  @Test
  void createTriggersHaveNoRecordBefore() {
    database.command("sql", "CREATE TRIGGER tc AFTER CREATE ON TYPE P EXECUTE JAVA '" + RecordingTrigger.class.getName() + "'");

    database.transaction(() -> database.command("sql", "INSERT INTO P SET name = 'n'"));

    assertThat(SEEN).containsExactly("n<-null");
  }

  @Test
  void beforeJavaTriggersGetTheRecordBeforeTheUpdateAsTheirThirdArgument() {
    database.command("sql", "CREATE TRIGGER tjava BEFORE UPDATE ON TYPE P EXECUTE JAVA '" + RecordingTrigger.class.getName() + "'");

    database.transaction(() -> database.command("sql", "UPDATE P SET name = 'b'"));

    assertThat(SEEN).containsExactly("b<-a");
  }

  @Test
  void beforeJavaScriptTriggersSeeTheRecordBeforeTheUpdate() {
    database.command("sql", "CREATE TRIGGER tj BEFORE UPDATE ON TYPE P EXECUTE JAVASCRIPT "
        + "'database.command(\"sql\", \"INSERT INTO Audit SET k = ?, o = ?, n = ?\", \"js\", oldRecord.get(\"name\"), record.get(\"name\"))'");

    database.transaction(() -> database.command("sql", "UPDATE P SET name = 'b'"));

    assertThat(audit("SELECT o, n FROM Audit WHERE k = 'js'")).isEqualTo("a->b");
  }

  /**
   * Without a transaction the update is written at once, and the record is handed the new content as its buffer before the AFTER
   * listeners run: the stored image has to be read before the write, or {@code oldRecord} is the record itself.
   */
  @Test
  void anUpdateWithoutATransactionGivesTheAfterTriggerTheRecordBeforeTheUpdate() {
    database.command("sql", "CREATE TRIGGER tb BEFORE UPDATE ON TYPE P EXECUTE JAVA '" + RecordingTrigger.class.getName() + "'");
    database.command("sql", "CREATE TRIGGER ta AFTER UPDATE ON TYPE P EXECUTE JAVA '" + RecordingTrigger.class.getName() + "'");
    final MutableDocument record = readP();

    database.setAutoTransaction(true);
    try {
      record.set("name", "b").save();
    } finally {
      database.setAutoTransaction(false);
    }

    assertThat(SEEN).containsExactly("b<-a", "b<-a");
    database.transaction(() -> assertThat(readP().getString("name")).isEqualTo("b"));
  }

  @Test
  void anUpdateWithoutATransactionGivesTheAfterSqlTriggerTheRecordBeforeTheUpdate() {
    database.command("sql", "CREATE TRIGGER ta AFTER UPDATE ON TYPE P EXECUTE SQL "
        + "'INSERT INTO Audit SET k = \"after\", o = $oldRecord.name, n = $record.name'");
    final MutableDocument record = readP();

    database.setAutoTransaction(true);
    try {
      record.set("name", "b").save();
    } finally {
      database.setAutoTransaction(false);
    }

    assertThat(audit("SELECT o, n FROM Audit WHERE k = 'after'")).isEqualTo("a->b");
  }

  /** The second update of one record handed to the same trigger: each one is given the content the first one wrote. */
  @Test
  void eachUpdateWithoutATransactionIsGivenTheContentTheLastOneWrote() {
    database.command("sql", "CREATE TRIGGER ta AFTER UPDATE ON TYPE P EXECUTE JAVA '" + RecordingTrigger.class.getName() + "'");
    final MutableDocument record = readP();

    database.setAutoTransaction(true);
    try {
      record.set("name", "b").save();
      record.set("name", "c").save();
    } finally {
      database.setAutoTransaction(false);
    }

    assertThat(SEEN).containsExactly("b<-a", "c<-b");
  }

  /** An asynchronous update with a callback keeps the record, which is then given the new content before the AFTER listeners run. */
  @Test
  void anAsynchronousUpdateWithACallbackGivesTheAfterTriggerTheRecordBeforeTheUpdate() {
    database.command("sql", "CREATE TRIGGER ta AFTER UPDATE ON TYPE P EXECUTE JAVA '" + RecordingTrigger.class.getName() + "'");
    final MutableDocument record = readP();
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AtomicInteger updated = new AtomicInteger();

    database.async().updateRecord(record.set("name", "b"), saved -> updated.incrementAndGet(), failure::set);
    database.async().waitCompletion();

    assertThat(failure.get()).isNull();
    assertThat(updated.get()).isEqualTo(1);
    assertThat(SEEN).containsExactly("b<-a");
  }

  /**
   * The update of a transaction is written at its commit, so the record keeps the image it was read as until then: the one an
   * update replaces is the one stored before the transaction, for every update of it. A trigger cannot be given the content an
   * earlier statement of the same transaction assigned, which exists only in the properties of the record being modified.
   */
  @Test
  void aRecordUpdatedTwiceInOneTransactionIsGivenTheImageStoredBeforeTheTransactionBothTimes() {
    database.command("sql", "CREATE TRIGGER ta AFTER UPDATE ON TYPE P EXECUTE JAVA '" + RecordingTrigger.class.getName() + "'");

    database.transaction(() -> {
      database.command("sql", "UPDATE P SET name = 'b'");
      database.command("sql", "UPDATE P SET name = 'c'");
    });

    assertThat(SEEN).containsExactly("b<-a", "c<-a");
    assertThat(audit("SELECT name AS o, name AS n FROM P")).isEqualTo("c->c");
  }

  /** A trigger body that updates other records fires their triggers without taking the record it was given away from the next one. */
  @Test
  void aTriggerThatUpdatesAnotherRecordLeavesTheRecordBeforeTheUpdateToTheNextTrigger() {
    database.command("sql", "CREATE DOCUMENT TYPE Q");
    database.transaction(() -> database.command("sql", "INSERT INTO Q SET name = 'q0'"));
    database.command("sql", "CREATE TRIGGER t1 AFTER UPDATE ON TYPE P EXECUTE JAVA '" + UpdatingTrigger.class.getName() + "'");
    database.command("sql", "CREATE TRIGGER t2 AFTER UPDATE ON TYPE P EXECUTE JAVA '" + RecordingTrigger.class.getName() + "'");
    database.command("sql", "CREATE TRIGGER t3 AFTER UPDATE ON TYPE Q EXECUTE JAVA '" + RecordingTrigger.class.getName() + "'");
    final MutableDocument record = readP();

    database.setAutoTransaction(true);
    try {
      record.set("name", "b").save();
    } finally {
      database.setAutoTransaction(false);
    }

    assertThat(SEEN).containsExactly("q1<-q0", "b<-a");
  }

  /** A record that holds no content (built over an identity, to overwrite what is stored) has no record before the update. */
  @Test
  void aRecordOverwrittenByItsIdentityHasNoRecordBeforeTheUpdateInATransaction() {
    database.command("sql", "CREATE TRIGGER tb BEFORE UPDATE ON TYPE P EXECUTE JAVA '" + RecordingTrigger.class.getName() + "'");
    database.command("sql", "CREATE TRIGGER ta AFTER UPDATE ON TYPE P EXECUTE JAVA '" + RecordingTrigger.class.getName() + "'");
    final RID rid = readP().getIdentity();

    database.transaction(() -> overwrite(rid, "z"));

    assertThat(SEEN).containsExactly("z<-null", "z<-null");
  }

  /** The write that is made at once has just given such a record its new content: it is not the old one either. */
  @Test
  void aRecordOverwrittenByItsIdentityHasNoRecordBeforeTheUpdateWithoutATransaction() {
    database.command("sql", "CREATE TRIGGER tb BEFORE UPDATE ON TYPE P EXECUTE JAVA '" + RecordingTrigger.class.getName() + "'");
    database.command("sql", "CREATE TRIGGER ta AFTER UPDATE ON TYPE P EXECUTE JAVA '" + RecordingTrigger.class.getName() + "'");
    final RID rid = readP().getIdentity();

    database.setAutoTransaction(true);
    try {
      overwrite(rid, "z");
    } finally {
      database.setAutoTransaction(false);
    }

    assertThat(SEEN).containsExactly("z<-null", "z<-null");
  }

  private void overwrite(final RID rid, final String name) {
    final MutableDocument overwritten = database.newDocument("P");
    ((RecordInternal) overwritten).setIdentity(rid);
    overwritten.set("name", name).save();
  }

  private MutableDocument readP() {
    try (final ResultSet rs = database.query("sql", "SELECT FROM P")) {
      return rs.next().getElement().get().asDocument().modify();
    }
  }

  private String audit(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      final Result row = rs.next();
      return row.<String>getProperty("o") + "->" + row.<String>getProperty("n");
    }
  }
}
