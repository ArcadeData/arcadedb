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
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.event.BeforeRecordCreateListener;
import com.arcadedb.event.BeforeRecordUpdateListener;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.LocalDocumentType;
import com.arcadedb.schema.MaterializedViewRefreshMode;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Issue #14976: the record was validated before the BEFORE CREATE / BEFORE UPDATE listeners and triggers ran, so whatever they
 * wrote was stored without being checked against MANDATORY, NOTNULL, MIN/MAX, REGEXP and READONLY. The same write sent by the
 * client is refused.
 */
class BeforeTriggerWriteValidationTest extends TestHelper {
  private RID rid;

  @BeforeEach
  void createSchema() {
    database.command("sql", "CREATE DOCUMENT TYPE D");
    database.command("sql", "CREATE PROPERTY D.m STRING (MANDATORY true)");
    database.command("sql", "CREATE PROPERTY D.nn STRING (NOTNULL true)");
    database.command("sql", "CREATE PROPERTY D.mx INTEGER (MAX 10)");
    database.command("sql", "CREATE PROPERTY D.re STRING (REGEXP '[a-z]+')");
    database.command("sql", "CREATE PROPERTY D.ro STRING (READONLY true)");
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "INSERT INTO D SET m = 'x', nn = 'y', mx = 1, re = 'abc', ro = 'orig'")) {
        rid = rs.next().getIdentity().get();
      }
    });
  }

  @Test
  void aJavaScriptBeforeUpdateTriggerCannotBreakAnyConstraint() {
    final String[] writes = { "record.remove(\"m\")", "record.set(\"nn\", null)", "record.set(\"mx\", 999)",
        "record.set(\"re\", \"UPPER 123\")", "record.set(\"ro\", \"changed\")" };
    for (final String write : writes) {
      database.command("sql", "CREATE TRIGGER bu BEFORE UPDATE ON TYPE D EXECUTE JAVASCRIPT '" + write + "; true'");

      assertThat(catchThrowable(() -> database.transaction(() -> database.command("sql", "UPDATE D SET a = 1"))))
          .as(write).isInstanceOf(ValidationException.class);

      database.command("sql", "DROP TRIGGER bu");
    }

    assertUnchanged();
    assertThat(database.command("sql", "CHECK DATABASE").next().<Number>getProperty("totalConstraintViolations").longValue()).isZero();
  }

  @Test
  void aJavaScriptBeforeCreateTriggerCannotBreakAConstraint() {
    database.command("sql", "CREATE TRIGGER bc BEFORE CREATE ON TYPE D EXECUTE JAVASCRIPT 'record.set(\"mx\", 999); true'");
    assertThat(catchThrowable(() -> database.transaction(
        () -> database.command("sql", "INSERT INTO D SET m = 'x', nn = 'y', mx = 1, re = 'abc', ro = 'r'"))))
        .isInstanceOf(ValidationException.class);
    database.command("sql", "DROP TRIGGER bc");

    database.command("sql", "CREATE TRIGGER bc BEFORE CREATE ON TYPE D EXECUTE JAVASCRIPT 'record.set(\"nn\", null); true'");
    assertThat(catchThrowable(() -> database.transaction(
        () -> database.command("sql", "INSERT INTO D SET m = 'x', nn = 'y', mx = 1, re = 'abc', ro = 'r'"))))
        .isInstanceOf(ValidationException.class);

    assertThat(database.countType("D", false)).isEqualTo(1);
  }

  @Test
  void validWritesOfATriggerAreStoredAndReadonlyIsComparedWithTheStoredRecord() {
    database.command("sql", "CREATE TRIGGER bu BEFORE UPDATE ON TYPE D EXECUTE JAVASCRIPT 'record.set(\"mx\", 5); true'");
    database.command("sql", "CREATE TRIGGER bc BEFORE CREATE ON TYPE D EXECUTE JAVASCRIPT 'record.set(\"re\", \"filled\"); true'");

    database.transaction(() -> database.command("sql", "UPDATE D SET a = 1"));
    database.transaction(() -> database.command("sql", "INSERT INTO D SET m = 'x', nn = 'y', ro = 'r'"));

    final Document updated = rid.asDocument(true);
    assertThat(updated.getInteger("mx")).isEqualTo(5);
    assertThat(updated.getString("ro")).isEqualTo("orig");
    assertThat(database.query("sql", "SELECT FROM D WHERE re = 'filled'").stream().count()).isEqualTo(1);
  }

  @Test
  void javaListenersOfTheTypeAndOfTheDatabaseAreValidatedToo() {
    final BeforeRecordUpdateListener onUpdate = record -> {
      ((MutableDocument) record).set("mx", 999);
      return true;
    };
    database.getSchema().getType("D").getEvents().registerListener(onUpdate);
    try {
      assertThat(catchThrowable(() -> database.transaction(() -> rid.asDocument(true).modify().set("a", 1).save())))
          .isInstanceOf(ValidationException.class);
    } finally {
      database.getSchema().getType("D").getEvents().unregisterListener(onUpdate);
    }

    final BeforeRecordCreateListener onCreate = record -> {
      ((MutableDocument) record).remove("m");
      return true;
    };
    database.getEvents().registerListener(onCreate);
    try {
      assertThat(catchThrowable(() -> database.transaction(
          () -> database.newDocument("D").set("m", "x").set("nn", "y").set("ro", "r").save())))
          .isInstanceOf(ValidationException.class);
    } finally {
      database.getEvents().unregisterListener(onCreate);
    }

    assertUnchanged();
    assertThat(database.countType("D", false)).isEqualTo(1);
  }

  @Test
  void aRestoreIsValidatedAfterItsBeforeCreateTriggerToo() {
    database.transaction(() -> deleteRecordAtLowLevel(database, rid));
    database.command("sql", "CREATE TRIGGER bc BEFORE CREATE ON TYPE D EXECUTE JAVASCRIPT 'record.set(\"mx\", 999); true'");

    assertThat(catchThrowable(() -> database.transaction(() -> database.command("sql",
        "RESTORE DOCUMENT D RID " + rid + " SET m = 'x', nn = 'y', mx = 1, re = 'abc', ro = 'orig'"))))
        .isInstanceOf(ValidationException.class);

    // nothing was written: the slot is still free
    assertThat(catchThrowable(() -> database.lookupByRID(rid, true))).isInstanceOf(RecordNotFoundException.class);
  }

  /**
   * The capture of a grouped incremental materialized view is a BEFORE UPDATE listener on every source type, and it only reads the
   * record: it must not make every update of the type validate twice. A listener that may write the record, next to it, does.
   */
  @Test
  void theCaptureOfAGroupedMaterializedViewIsNotAListenerThatWritesTheRecord() {
    // a trigger anywhere in the database is what makes a write look at the registries the capture is registered on
    database.command("sql", "CREATE DOCUMENT TYPE Other");
    database.command("sql", "CREATE TRIGGER elsewhere BEFORE UPDATE ON TYPE Other EXECUTE JAVASCRIPT 'true'");

    final LocalDocumentType type = (LocalDocumentType) database.getSchema().getType("D");
    assertThat(type.hasBeforeUpdateListeners()).isFalse();
    assertThat(type.hasRecordWritingBeforeUpdateListeners()).isFalse();

    database.transaction(() -> database.getSchema().buildMaterializedView().withName("DByM")
        .withQuery("SELECT m, count(*) AS n, sum(mx) AS s FROM D GROUP BY m").withRefreshMode(MaterializedViewRefreshMode.INCREMENTAL)
        .create());

    // the capture is registered (only a grouped view registers one), and it is the one listener that is not counted as a writer
    assertThat(type.hasBeforeUpdateListeners()).isTrue();
    assertThat(type.hasRecordWritingBeforeUpdateListeners()).isFalse();

    // the update itself is still validated, and the view follows it
    assertThat(catchThrowable(() -> database.transaction(() -> database.command("sql", "UPDATE D SET mx = 999"))))
        .isInstanceOf(ValidationException.class);
    database.transaction(() -> database.command("sql", "UPDATE D SET mx = 7"));
    assertThat(database.query("sql", "SELECT s FROM DByM").next().<Number>getProperty("s").longValue()).isEqualTo(7);

    // a trigger next to the capture is a writer, and what it writes is validated
    database.command("sql", "CREATE TRIGGER bu BEFORE UPDATE ON TYPE D EXECUTE JAVASCRIPT 'record.set(\"mx\", 999); true'");
    assertThat(type.hasRecordWritingBeforeUpdateListeners()).isTrue();
    assertThat(catchThrowable(() -> database.transaction(() -> database.command("sql", "UPDATE D SET a = 1"))))
        .isInstanceOf(ValidationException.class);

    database.command("sql", "DROP TRIGGER bu");
    assertThat(type.hasRecordWritingBeforeUpdateListeners()).isFalse();

    // so is a listener registered through the API, on the type or on the database, and the count is given back
    final BeforeRecordUpdateListener writer = record -> {
      ((MutableDocument) record).set("mx", 999);
      return true;
    };
    type.getEvents().registerListener(writer);
    type.getEvents().registerListener(writer);
    try {
      assertThat(type.hasRecordWritingBeforeUpdateListeners()).isTrue();
      assertThat(catchThrowable(() -> database.transaction(() -> database.command("sql", "UPDATE D SET a = 1"))))
          .isInstanceOf(ValidationException.class);
    } finally {
      type.getEvents().unregisterListener(writer);
    }
    type.getEvents().unregisterListener(writer);
    assertThat(type.hasRecordWritingBeforeUpdateListeners()).isFalse();

    database.transaction(() -> database.command("sql", "UPDATE D SET mx = 3"));
    assertThat(database.query("sql", "SELECT s FROM DByM").next().<Number>getProperty("s").longValue()).isEqualTo(3);
    assertThat(rid.asDocument(true).getInteger("mx")).isEqualTo(3);
  }

  private void assertUnchanged() {
    final Document stored = rid.asDocument(true);
    assertThat(stored.getString("m")).isEqualTo("x");
    assertThat(stored.getString("nn")).isEqualTo("y");
    assertThat(stored.getInteger("mx")).isEqualTo(1);
    assertThat(stored.getString("re")).isEqualTo("abc");
    assertThat(stored.getString("ro")).isEqualTo("orig");
    assertThat(stored.has("a")).isFalse();
  }
}
