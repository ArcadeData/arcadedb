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
package com.arcadedb.database;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DocumentValidator.ReadonlyDeferral;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.index.Index;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #12722: {@link DocumentValidator#deferReadonlyChecks} lets a restore complete a READONLY property in a second write. The scope
 * is for one record instance and the properties it names, on the thread that opened it, and for nothing else.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class DocumentValidatorReadonlyDeferralTest extends TestHelper {
  private RID first;
  private RID second;

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE DOCUMENT TYPE Holder");
    database.command("sql", "CREATE PROPERTY Holder.a STRING (readonly true)");
    database.command("sql", "CREATE PROPERTY Holder.b STRING (readonly true)");
    database.command("sql", "CREATE PROPERTY Holder.must STRING");
    database.transaction(() -> {
      first = database.newDocument("Holder").set("a", "a0").set("b", "b0").set("must", "m").save().getIdentity();
      second = database.newDocument("Holder").set("a", "a0").set("b", "b0").set("must", "m").save().getIdentity();
    });
    database.command("sql", "ALTER PROPERTY Holder.must MANDATORY true");
  }

  @Test
  void withoutAScopeTheRewriteIsRefused() {
    assertRefused(first, "a");
  }

  @Test
  void theNamedPropertyOfTheNamedRecordIsRewritten() {
    database.transaction(() -> {
      final MutableDocument doc = modify(first).set("a", "a1");
      try (final ReadonlyDeferral ignored = DocumentValidator.deferReadonlyChecks(doc, Set.of("a"))) {
        doc.save();
      }
    });
    assertThat(valueOf(first, "a")).isEqualTo("a1");
  }

  @Test
  void anotherReadonlyPropertyOfTheSameRecordIsStillRefused() {
    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument doc = modify(first).set("a", "a1").set("b", "b1");
      try (final ReadonlyDeferral ignored = DocumentValidator.deferReadonlyChecks(doc, Set.of("a"))) {
        doc.save();
      }
    })).isInstanceOf(ValidationException.class).hasMessageContaining("Holder.b").hasMessageContaining("immutable");
    assertThat(valueOf(first, "a")).isEqualTo("a0");
    assertThat(valueOf(first, "b")).isEqualTo("b0");
  }

  /** What a listener or a trigger of the deferred write does to another record is as refused as it is outside the scope. */
  @Test
  void anotherRecordWrittenInTheScopeIsStillRefused() {
    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument doc = modify(first).set("a", "a1");
      try (final ReadonlyDeferral ignored = DocumentValidator.deferReadonlyChecks(doc, Set.of("a"))) {
        modify(second).set("a", "a1").save();
      }
    })).isInstanceOf(ValidationException.class).hasMessageContaining("immutable");
    assertThat(valueOf(second, "a")).isEqualTo("a0");
  }

  /** The scope is for the instance it was opened with: the same record loaded again is another write. */
  @Test
  void anotherCopyOfTheSameRecordIsStillRefused() {
    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument doc = modify(first).set("a", "a1");
      try (final ReadonlyDeferral ignored = DocumentValidator.deferReadonlyChecks(doc, Set.of("a"))) {
        modify(first).set("a", "a2").save();
      }
    })).isInstanceOf(ValidationException.class).hasMessageContaining("immutable");
    assertThat(valueOf(first, "a")).isEqualTo("a0");
  }

  @Test
  void everyOtherConstraintIsStillChecked() {
    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument doc = modify(first).set("a", "a1");
      doc.remove("must");
      try (final ReadonlyDeferral ignored = DocumentValidator.deferReadonlyChecks(doc, Set.of("a"))) {
        doc.save();
      }
    })).isInstanceOf(ValidationException.class).hasMessageContaining("Holder.must");
  }

  @Test
  void theCheckIsBackWhenTheScopeEndsWhateverHappenedInIt() {
    database.transaction(() -> {
      final MutableDocument doc = modify(first).set("a", "a1");
      try (final ReadonlyDeferral ignored = DocumentValidator.deferReadonlyChecks(doc, Set.of("a"))) {
        throw new IllegalStateException("the restore failed");
      } catch (final IllegalStateException expected) {
        // the scope was closed on the way out
      }
      assertThatThrownBy(doc::save).isInstanceOf(ValidationException.class).hasMessageContaining("immutable");
    });
  }

  @Test
  void scopesNest() {
    database.transaction(() -> {
      final MutableDocument one = modify(first).set("a", "a1");
      final MutableDocument two = modify(second).set("b", "b1");
      try (final ReadonlyDeferral outer = DocumentValidator.deferReadonlyChecks(one, Set.of("a"))) {
        try (final ReadonlyDeferral inner = DocumentValidator.deferReadonlyChecks(two, Set.of("b"))) {
          // the inner scope does not hide the outer one
          one.save();
          two.save();
        }
        // the inner scope's end does not end the outer one, and ends its own
        one.set("a", "a2").save();
        assertThatThrownBy(() -> two.set("b", "b2").save()).isInstanceOf(ValidationException.class).hasMessageContaining("immutable");
        two.set("b", "b1");
      }
      assertThatThrownBy(() -> one.set("a", "a3").save()).isInstanceOf(ValidationException.class).hasMessageContaining("immutable");
      one.set("a", "a2");
    });
    assertThat(valueOf(first, "a")).isEqualTo("a2");
    assertThat(valueOf(second, "b")).isEqualTo("b1");
  }

  /** A second close ends nothing: it cannot lift the deferral of an enclosing scope. */
  @Test
  void closingAScopeTwiceEndsItOnce() {
    database.transaction(() -> {
      final MutableDocument doc = modify(first).set("a", "a1");
      try (final ReadonlyDeferral outer = DocumentValidator.deferReadonlyChecks(doc, Set.of("a"))) {
        final ReadonlyDeferral inner = DocumentValidator.deferReadonlyChecks(doc, Set.of("b"));
        inner.close();
        inner.close();
        // the outer scope is still open
        doc.save();
      }
    });
    assertThat(valueOf(first, "a")).isEqualTo("a1");
    assertRefused(first, "a");
  }

  /** A scope closed before one opened inside it leaves the inner one open, and the inner one's close leaves nothing behind. */
  @Test
  void aScopeClosedBeforeTheOneInsideItEndsOnlyItself() {
    database.transaction(() -> {
      final MutableDocument doc = modify(first).set("a", "a1").set("b", "b1");
      final ReadonlyDeferral outer = DocumentValidator.deferReadonlyChecks(doc, Set.of("a"));
      final ReadonlyDeferral inner = DocumentValidator.deferReadonlyChecks(doc, Set.of("b"));
      outer.close();
      assertThatThrownBy(doc::save).isInstanceOf(ValidationException.class).hasMessageContaining("Holder.a");
      doc.set("a", "a0");
      doc.save();
      inner.close();
      assertThatThrownBy(() -> doc.set("b", "b2").save()).isInstanceOf(ValidationException.class).hasMessageContaining("Holder.b");
      doc.set("b", "b1");
    });
    assertThat(valueOf(first, "a")).isEqualTo("a0");
    assertThat(valueOf(first, "b")).isEqualTo("b1");
  }

  /** A scope closed from another thread is a mistake that is reported, and the thread that opened it keeps its deferral. */
  @Test
  void aScopeClosedFromAnotherThreadIsRefused() {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    database.transaction(() -> {
      final MutableDocument doc = modify(first).set("a", "a1");
      try (final ReadonlyDeferral scope = DocumentValidator.deferReadonlyChecks(doc, Set.of("a"))) {
        final Thread thread = new Thread(() -> {
          try {
            scope.close();
          } catch (final Throwable t) {
            failure.set(t);
          }
        });
        thread.start();
        join(thread);
        // still deferred here
        doc.save();
      }
    });
    assertThat(failure.get()).isInstanceOf(IllegalStateException.class).hasMessageContaining("thread that opened it");
    assertThat(valueOf(first, "a")).isEqualTo("a1");
    assertRefused(first, "a");
  }

  /** A scope open on one thread relaxes nothing for another one, whatever it writes. */
  @Test
  void aScopeBelongsToItsThread() {
    final AtomicReference<Throwable> otherThreadFailure = new AtomicReference<>();
    database.transaction(() -> {
      final MutableDocument doc = modify(first).set("a", "a1");
      try (final ReadonlyDeferral ignored = DocumentValidator.deferReadonlyChecks(doc, Set.of("a"))) {
        final Thread thread = new Thread(() -> {
          try {
            DocumentValidator.validate(doc);
          } catch (final Throwable t) {
            otherThreadFailure.set(t);
          }
        });
        thread.start();
        join(thread);
      }
    });
    assertThat(otherThreadFailure.get()).isInstanceOf(ValidationException.class).hasMessageContaining("immutable");
  }

  private MutableDocument modify(final RID rid) {
    return database.lookupByRID(rid, true).asDocument().modify();
  }

  private String valueOf(final RID rid, final String property) {
    final String[] value = new String[1];
    database.transaction(() -> value[0] = database.lookupByRID(rid, true).asDocument().getString(property));
    return value[0];
  }

  private void assertRefused(final RID rid, final String property) {
    assertThatThrownBy(() -> database.transaction(() -> modify(rid).set(property, "refused").save())).isInstanceOf(
        ValidationException.class).hasMessageContaining("immutable");
  }

  private static void join(final Thread thread) {
    try {
      thread.join();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  /*
   * Issue #12612: in a transaction a {@code save()} validates the record and queues the very instance for the commit, which serializes it
   * as it is then. A property assigned between the last {@code save()} and the commit was therefore written without any validation:
   * {@code d.set("age", 30).save(); d.set("age", 500);} committed {@code age = 500} over a MAX of 120, when the same value passed to
   * {@code save()} is refused. The commit now validates every queued record a property was assigned to since its last save, so it refuses
   * what the save would have refused, and rolls the whole transaction back.
   */
  private RID person;

  private RID other;

  private RID knows;

  private void createPersonSchema() {
    database.command("sql", "CREATE VERTEX TYPE Person");
    database.command("sql", "CREATE PROPERTY Person.age INTEGER (MIN 0, MAX 120)");
    database.command("sql", "CREATE PROPERTY Person.name STRING (MANDATORY true, NOTNULL true)");
    database.command("sql", "CREATE PROPERTY Person.code STRING (REGEXP '[A-Z]{3}')");
    database.command("sql", "CREATE PROPERTY Person.ssn STRING (READONLY true)");
    database.command("sql", "CREATE INDEX ON Person (age) NOTUNIQUE");
    database.command("sql", "CREATE DOCUMENT TYPE Address");
    database.command("sql", "CREATE PROPERTY Address.city STRING (MANDATORY true)");
    database.command("sql", "CREATE PROPERTY Person.address EMBEDDED OF Address");
    database.command("sql", "CREATE EDGE TYPE Knows");
    database.command("sql", "CREATE PROPERTY Knows.weight INTEGER (MAX 5)");

    database.transaction(() -> {
      final MutableVertex p = database.newVertex("Person").set("age", 20, "name", "Ann", "code", "ABC", "ssn", "123").save();
      final MutableVertex o = database.newVertex("Person").set("age", 40, "name", "Bob", "code", "XYZ", "ssn", "456").save();
      person = p.getIdentity();
      other = o.getIdentity();
      knows = p.newEdge("Knows", o, "weight", 1).getIdentity();
    });
  }

  private MutableDocument load(final RID rid) {
    return database.lookupByRID(rid, true).asDocument().modify();
  }

  private void assertPersonUnchanged() {
    final Document stored = database.lookupByRID(person, true).asDocument();
    assertThat(stored.getInteger("age")).isEqualTo(20);
    assertThat(stored.getString("name")).isEqualTo("Ann");
    assertThat(stored.getString("code")).isEqualTo("ABC");
    assertThat(stored.getString("ssn")).isEqualTo("123");
    assertThat(stored.has("note")).isFalse();
    assertThat(stored.has("address")).isFalse();
  }

  private void assertCheckDatabaseFindsNoIndexDisagreement() {
    try (final ResultSet rs = database.command("sql", "CHECK DATABASE")) {
      final Result check = rs.next();
      assertThat(check.<Long>getProperty("staleIndexEntries")).isZero();
      assertThat(check.<Long>getProperty("missingIndexEntries")).isZero();
    }
  }

  /**
   * Saves the person with a valid change, then makes {@code afterSave} and commits: the commit has to be refused naming the property, and
   * nothing of the transaction, the other record it saved included, may be stored.
   */
  private void assertCommitRefuses(final String property, final Consumer<MutableDocument> afterSave) {
    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument d = load(person);
      d.set("note", "saved").save();
      load(other).set("age", 41).save();
      afterSave.accept(d);
    })).isInstanceOf(ValidationException.class).hasMessageContaining(property);

    assertThat(database.isTransactionActive()).isFalse();
    assertPersonUnchanged();
    assertThat(database.lookupByRID(other, true).asDocument().getInteger("age")).isEqualTo(40);
    assertCheckDatabaseFindsNoIndexDisagreement();
  }

  // Regression: #12612
  @Test
  void aValueOverTheMaxAssignedAfterTheSaveIsRefusedByTheCommit() {
    createPersonSchema();
    assertCommitRefuses("age", d -> d.set("age", 500));

    final Index byAge = database.getSchema().getType("Person").getPolymorphicIndexByProperties("age");
    assertThat(byAge.get(new Object[] { 500 }).hasNext()).as("the refused key is not indexed").isFalse();
    assertThat(byAge.get(new Object[] { 20 }).next().getIdentity()).isEqualTo(person);
  }

  // Regression: #12612
  @Test
  void aValueUnderTheMinAssignedAfterTheSaveIsRefusedByTheCommit() {
    createPersonSchema();
    assertCommitRefuses("age", d -> d.set("age", -1));
  }

  // Regression: #12612
  @Test
  void aMandatoryPropertyRemovedAfterTheSaveIsRefusedByTheCommit() {
    createPersonSchema();
    assertCommitRefuses("name", d -> d.remove("name"));
  }

  // Regression: #12612
  @Test
  void aNullAssignedToANotNullPropertyAfterTheSaveIsRefusedByTheCommit() {
    createPersonSchema();
    assertCommitRefuses("name", d -> d.set("name", null));
  }

  // Regression: #12612
  @Test
  void aValueThatDoesNotMatchTheRegexpAssignedAfterTheSaveIsRefusedByTheCommit() {
    createPersonSchema();
    assertCommitRefuses("code", d -> d.set("code", "abc"));
  }

  // Regression: #12612
  @Test
  void aReadonlyPropertyChangedAfterTheSaveIsRefusedByTheCommit() {
    createPersonSchema();
    assertCommitRefuses("ssn", d -> d.set("ssn", "999"));
  }

  // Regression: #12612
  @Test
  void anEmbeddedDocumentAssignedAfterTheSaveIsValidatedByTheCommit() {
    createPersonSchema();
    // the embedded document misses its own MANDATORY property: validated with the record that holds it, as by the save
    assertCommitRefuses("city", d -> d.newEmbeddedDocument("Address", "address").set("street", "Main"));
  }

  // Regression: #12612
  @Test
  void anEdgePropertyAssignedAfterTheSaveIsRefusedByTheCommit() {
    createPersonSchema();
    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableEdge e = database.lookupByRID(knows, true).asEdge().modify();
      e.set("weight", 2).save();
      e.set("weight", 99);
    })).isInstanceOf(ValidationException.class).hasMessageContaining("weight");

    assertThat(database.lookupByRID(knows, true).asEdge().getInteger("weight")).isEqualTo(1);
  }

  // Regression: #12612
  @Test
  void aRecordCreatedInTheTransactionAndSavedAgainIsValidatedByTheCommit() {
    createPersonSchema();
    final long before = countPersons();
    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableVertex v = database.newVertex("Person").set("age", 1, "name", "New").save();
      v.set("age", 2).save();
      v.set("age", 121);
    })).isInstanceOf(ValidationException.class).hasMessageContaining("age");

    assertThat(countPersons()).isEqualTo(before);
    try (final ResultSet rs = database.query("sql", "SELECT FROM Person WHERE name = 'New'")) {
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /** A scan, not the cached counter of {@code count(*)}: ground truth for a rollback. */
  private long countPersons() {
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM Person")) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  // Regression: #12612
  @Test
  void aSaveRefusedOnAQueuedRecordDoesNotLetTheRefusedValueReachTheCommit() {
    createPersonSchema();
    // the caller handles the refusal and goes on: the refused value is still on the instance the transaction queued, and was stored
    database.begin();
    final MutableDocument d = load(person);
    d.set("note", "saved").save();
    d.set("age", 500);
    assertThatThrownBy(d::save).isInstanceOf(ValidationException.class);

    assertThatThrownBy(database::commit).isInstanceOf(ValidationException.class).hasMessageContaining("age");
    assertThat(database.isTransactionActive()).isFalse();
    assertPersonUnchanged();
  }

  // Regression: #12612
  @Test
  void aValidValueAssignedAfterTheSaveIsCommitted() {
    createPersonSchema();
    database.transaction(() -> {
      final MutableDocument d = load(person);
      d.set("age", 30).save();
      d.set("age", 31);
      d.set("code", "DEF");
      d.newEmbeddedDocument("Address", "address").set("city", "Rome");
      final MutableEdge e = database.lookupByRID(knows, true).asEdge().modify();
      e.set("weight", 2).save();
      e.set("weight", 5);
    });

    final Document stored = database.lookupByRID(person, true).asDocument();
    assertThat(stored.getInteger("age")).isEqualTo(31);
    assertThat(stored.getString("code")).isEqualTo("DEF");
    assertThat(stored.getEmbedded("address").getString("city")).isEqualTo("Rome");
    assertThat(database.lookupByRID(knows, true).asEdge().getInteger("weight")).isEqualTo(5);
    final Index byAge = database.getSchema().getType("Person").getPolymorphicIndexByProperties("age");
    assertThat(byAge.get(new Object[] { 31 }).next().getIdentity()).isEqualTo(person);
    assertCheckDatabaseFindsNoIndexDisagreement();
  }

  // Regression: #12612
  @Test
  void anInvalidValuePutBackToAValidOneBeforeTheCommitIsCommitted() {
    createPersonSchema();
    database.transaction(() -> {
      final MutableDocument d = load(person);
      d.set("age", 30).save();
      d.set("age", 500);
      d.set("age", 32);
    });

    assertThat(database.lookupByRID(person, true).asDocument().getInteger("age")).isEqualTo(32);
  }

  // Regression: #12612
  @Test
  void aReadonlyPropertyAssignedItsOwnValueAfterTheSaveIsCommitted() {
    createPersonSchema();
    database.transaction(() -> {
      final MutableDocument d = load(person);
      d.set("age", 30).save();
      d.set("ssn", "123");
    });

    assertThat(database.lookupByRID(person, true).asDocument().getInteger("age")).isEqualTo(30);
  }

  // Regression: #12612
  @Test
  void aReadonlyValueWrittenUnderADeferralStaysAllowedForTheRestOfTheTransaction() {
    createPersonSchema();
    // the second write of a record a restore creates: the value it completes the record with is no alteration, at a later save or at
    // the commit, whatever was refused in between
    database.transaction(() -> {
      final MutableDocument d = load(person).set("ssn", "777");
      try (final DocumentValidator.ReadonlyDeferral ignored = DocumentValidator.deferReadonlyChecks(d, Set.of("ssn"))) {
        d.save();
      }
      assertThatThrownBy(() -> d.set("ssn", "888").save()).isInstanceOf(ValidationException.class).hasMessageContaining("ssn");
      d.set("ssn", "777");
      d.set("age", 33).save();
      d.set("age", 34);
    });

    final Document stored = database.lookupByRID(person, true).asDocument();
    assertThat(stored.getString("ssn")).isEqualTo("777");
    assertThat(stored.getInteger("age")).isEqualTo(34);
  }

  // Regression: #12612
  @Test
  void anotherReadonlyValueAssignedAfterADeferredWriteIsRefusedByTheCommit() {
    createPersonSchema();
    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument d = load(person).set("ssn", "777");
      try (final DocumentValidator.ReadonlyDeferral ignored = DocumentValidator.deferReadonlyChecks(d, Set.of("ssn"))) {
        d.save();
      }
      d.set("ssn", "888");
    })).isInstanceOf(ValidationException.class).hasMessageContaining("ssn");

    assertPersonUnchanged();
  }

  // Regression: #12612
  @Test
  void aDeferredWriteThatIsRefusedLeavesNoReadonlyValueAllowed() {
    createPersonSchema();
    // the deferred save fails on another constraint: it completed nothing, so its READONLY value is an alteration like any other
    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument d = load(person).set("ssn", "777").set("age", 500);
      try (final DocumentValidator.ReadonlyDeferral ignored = DocumentValidator.deferReadonlyChecks(d, Set.of("ssn"))) {
        assertThatThrownBy(d::save).isInstanceOf(ValidationException.class).hasMessageContaining("age");
      }
      d.set("age", 30).save();
    })).isInstanceOf(ValidationException.class).hasMessageContaining("ssn");

    assertPersonUnchanged();
  }

  // Regression: #12612
  @Test
  void aReadonlyContainerChangedInPlaceAfterADeferredWriteIsRefused() {
    createPersonSchema();
    // what is allowed is a snapshot of what the deferred write stored, not the list the record still holds
    database.command("sql", "CREATE PROPERTY Person.tags LIST (READONLY true)");

    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument d = load(other).set("tags", new ArrayList<>(List.of("a")));
      try (final DocumentValidator.ReadonlyDeferral ignored = DocumentValidator.deferReadonlyChecks(d, Set.of("tags"))) {
        d.save();
      }
      d.<String>getList("tags").add("b");
      d.set("age", 41).save();
    })).isInstanceOf(ValidationException.class).hasMessageContaining("tags");

    assertThat(database.lookupByRID(other, true).asDocument().has("tags")).isFalse();
  }

  // Regression: #12612
  @Test
  void aRecordReloadedAfterItsSaveIsCommittedAsTheStoredOne() {
    createPersonSchema();
    database.transaction(() -> {
      final MutableDocument d = load(person);
      d.set("age", 30).save();
      d.reload();
    });

    // the update is deferred to the commit, so the page the reload reads still holds the committed content: that is what is stored,
    // without validating it again (the reloaded record is not dirty), and the index follows it
    assertThat(database.lookupByRID(person, true).asDocument().getInteger("age")).isEqualTo(20);
    final Index byAge = database.getSchema().getType("Person").getPolymorphicIndexByProperties("age");
    assertThat(byAge.get(new Object[] { 20 }).next().getIdentity()).isEqualTo(person);
    assertThat(byAge.get(new Object[] { 30 }).hasNext()).isFalse();
    assertCheckDatabaseFindsNoIndexDisagreement();
  }
}
