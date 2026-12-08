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

import com.arcadedb.TestHelper;
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.index.vector.LSMVectorIndex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.Pair;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for issue #4935: updating the same indexed record more than once inside a single
 * transaction left a phantom index entry for every intermediate value. The eager in-transaction index
 * update diffed each save against the record's committed buffer (which never advances until commit,
 * because serialization is deferred) instead of against the previous in-transaction value, so the
 * intermediate ADD was never cancelled. On a unique index the phantom entry both resolved via lookup to
 * the wrong (final) record and blocked a later legitimate insert of the intermediate value.
 */
class DoubleUpdateInTransactionIndexTest extends TestHelper {

  private static final String TYPE_NAME = "Person";

  private void createSchema(final boolean unique) {
    final DocumentType type = database.getSchema().createDocumentType(TYPE_NAME);
    type.createProperty("email", String.class);
    database.getSchema()
        .buildTypeIndex(TYPE_NAME, new String[] { "email" })
        .withType(Schema.INDEX_TYPE.LSM_TREE)
        .withUnique(unique)
        .create();
  }

  @Test
  void doubleUpdateOnUniqueIndexLeavesNoPhantom() {
    createSchema(true);

    final MutableDocument[] holder = new MutableDocument[1];
    database.transaction(() -> holder[0] = database.newDocument(TYPE_NAME).set("email", "orig").save());
    final String rid = holder[0].getIdentity().toString();

    // Two updates of the SAME record inside a SINGLE transaction: orig -> mid -> final.
    database.transaction(() -> {
      final MutableDocument doc = holder[0].modify();
      doc.set("email", "mid");
      doc.save();
      doc.set("email", "final");
      doc.save();
    });

    // The intermediate value must not survive as a phantom index entry.
    assertThat(database.query("sql", "SELECT FROM " + TYPE_NAME + " WHERE email = 'mid'").hasNext())
        .as("no record should be found under the intermediate value 'mid'").isFalse();

    // The final value must resolve to the record.
    assertThat(database.query("sql", "SELECT FROM " + TYPE_NAME + " WHERE email = 'final'").next()
        .getIdentity().get().toString())
        .as("final value must resolve to the record").isEqualTo(rid);

    // The unique constraint must not be poisoned: inserting another record with the intermediate value must succeed.
    database.transaction(() -> database.newDocument(TYPE_NAME).set("email", "mid").save());
    assertThat(database.query("sql", "SELECT FROM " + TYPE_NAME + " WHERE email = 'mid'").hasNext())
        .as("a fresh record with the previously-intermediate value must be insertable and findable").isTrue();

    // Exactly two records exist overall (final + the new mid).
    assertThat(database.query("sql", "SELECT count(*) AS c FROM " + TYPE_NAME).next().<Long>getProperty("c"))
        .isEqualTo(2L);
  }

  @Test
  void doubleUpdateOnNonUniqueIndexLeavesNoPhantom() {
    createSchema(false);

    final MutableDocument[] holder = new MutableDocument[1];
    database.transaction(() -> holder[0] = database.newDocument(TYPE_NAME).set("email", "orig").save());
    final String rid = holder[0].getIdentity().toString();

    database.transaction(() -> {
      final MutableDocument doc = holder[0].modify();
      doc.set("email", "mid");
      doc.save();
      doc.set("email", "final");
      doc.save();
    });

    assertThat(database.query("sql", "SELECT FROM " + TYPE_NAME + " WHERE email = 'mid'").hasNext())
        .as("non-unique index must not keep a phantom 'mid' entry").isFalse();
    assertThat(database.query("sql", "SELECT FROM " + TYPE_NAME + " WHERE email = 'orig'").hasNext())
        .as("non-unique index must not keep the original 'orig' entry").isFalse();
    assertThat(database.query("sql", "SELECT FROM " + TYPE_NAME + " WHERE email = 'final'").next()
        .getIdentity().get().toString()).isEqualTo(rid);
  }

  @Test
  void tripleUpdateOnUniqueIndexLeavesNoPhantom() {
    createSchema(true);

    final MutableDocument[] holder = new MutableDocument[1];
    database.transaction(() -> holder[0] = database.newDocument(TYPE_NAME).set("email", "v0").save());

    database.transaction(() -> {
      final MutableDocument doc = holder[0].modify();
      doc.set("email", "v1");
      doc.save();
      doc.set("email", "v2");
      doc.save();
      doc.set("email", "v3");
      doc.save();
    });

    for (final String phantom : new String[] { "v0", "v1", "v2" })
      assertThat(database.query("sql", "SELECT FROM " + TYPE_NAME + " WHERE email = '" + phantom + "'").hasNext())
          .as("no phantom for intermediate value '" + phantom + "'").isFalse();
    assertThat(database.query("sql", "SELECT FROM " + TYPE_NAME + " WHERE email = 'v3'").hasNext()).isTrue();
  }

  @Test
  void compositeIndexDoubleUpdateLeavesNoPhantom() {
    final DocumentType type = database.getSchema().createDocumentType(TYPE_NAME);
    type.createProperty("firstName", String.class);
    type.createProperty("lastName", String.class);
    database.getSchema()
        .buildTypeIndex(TYPE_NAME, new String[] { "firstName", "lastName" })
        .withType(Schema.INDEX_TYPE.LSM_TREE)
        .withUnique(false)
        .create();

    final MutableDocument[] holder = new MutableDocument[1];
    database.transaction(() -> holder[0] = database.newDocument(TYPE_NAME)
        .set("firstName", "John").set("lastName", "Doe").save());
    final String rid = holder[0].getIdentity().toString();

    // Change one component per save: (John,Doe) -> (Jane,Doe) -> (Jane,Smith).
    database.transaction(() -> {
      final MutableDocument doc = holder[0].modify();
      doc.set("firstName", "Jane");
      doc.save();
      doc.set("lastName", "Smith");
      doc.save();
    });

    assertThat(database.query("sql",
        "SELECT FROM " + TYPE_NAME + " WHERE firstName = 'John' AND lastName = 'Doe'").hasNext())
        .as("original composite key must be gone").isFalse();
    assertThat(database.query("sql",
        "SELECT FROM " + TYPE_NAME + " WHERE firstName = 'Jane' AND lastName = 'Doe'").hasNext())
        .as("intermediate composite key must not survive as a phantom").isFalse();
    assertThat(database.query("sql",
        "SELECT FROM " + TYPE_NAME + " WHERE firstName = 'Jane' AND lastName = 'Smith'").next()
        .getIdentity().get().toString()).isEqualTo(rid);
  }

  @Test
  void firstUpdateKeepsKeyThenSecondChangesIt() {
    createSchema(true);

    final MutableDocument[] holder = new MutableDocument[1];
    database.transaction(() -> holder[0] = database.newDocument(TYPE_NAME).set("email", "stable").save());
    final String rid = holder[0].getIdentity().toString();

    // The FIRST save leaves the indexed key untouched (only a non-indexed property changes); only the SECOND
    // save moves the key. Locks in the snapshot-vs-original selection: the second diff must see 'stable' as
    // the previous value, whichever source it comes from.
    database.transaction(() -> {
      final MutableDocument doc = holder[0].modify();
      doc.set("age", 42);
      doc.save();
      doc.set("email", "moved");
      doc.save();
    });

    assertThat(database.query("sql", "SELECT FROM " + TYPE_NAME + " WHERE email = 'stable'").hasNext())
        .as("old key must be removed even though the first save did not change it").isFalse();
    assertThat(database.query("sql", "SELECT FROM " + TYPE_NAME + " WHERE email = 'moved'").next()
        .getIdentity().get().toString()).isEqualTo(rid);

    // The unique constraint must not be poisoned for the old value.
    database.transaction(() -> database.newDocument(TYPE_NAME).set("email", "stable").save());
  }

  @Test
  void keyChangeThenNoChangeThenKeyChangeInOneTransaction() {
    createSchema(true);

    final MutableDocument[] holder = new MutableDocument[1];
    database.transaction(() -> holder[0] = database.newDocument(TYPE_NAME).set("email", "v0").save());
    final String rid = holder[0].getIdentity().toString();

    // Save 1 changes the key (snapshot refreshed), save 2 changes only a non-indexed property (snapshot
    // refresh is SKIPPED because no index changed - the retained snapshot must still be accurate), save 3
    // changes the key again and must diff against save 1's state.
    database.transaction(() -> {
      final MutableDocument doc = holder[0].modify();
      doc.set("email", "v1");
      doc.save();
      doc.set("age", 7);
      doc.save();
      doc.set("email", "v2");
      doc.save();
    });

    for (final String gone : new String[] { "v0", "v1" })
      assertThat(database.query("sql", "SELECT FROM " + TYPE_NAME + " WHERE email = '" + gone + "'").hasNext())
          .as("no phantom for '" + gone + "'").isFalse();
    assertThat(database.query("sql", "SELECT FROM " + TYPE_NAME + " WHERE email = 'v2'").next()
        .getIdentity().get().toString()).isEqualTo(rid);

    // Unique constraint fully released for both stale values.
    database.transaction(() -> {
      database.newDocument(TYPE_NAME).set("email", "v0").save();
      database.newDocument(TYPE_NAME).set("email", "v1").save();
    });
  }

  @Test
  void listByItemIndexDoubleUpdateComputesDeltaAcrossSaves() {
    database.getSchema().createDocumentType(TYPE_NAME).createProperty("tags", java.util.List.class);
    database.command("sql", "CREATE INDEX ON " + TYPE_NAME + " (tags BY ITEM) NOTUNIQUE");

    final MutableDocument[] holder = new MutableDocument[1];
    database.transaction(() -> holder[0] = database.newDocument(TYPE_NAME)
        .set("tags", List.of("a", "b")).save());
    final String rid = holder[0].getIdentity().toString();

    // Two list replacements in one tx: [a,b] -> [b,c] -> [c,d].
    database.transaction(() -> {
      final MutableDocument doc = holder[0].modify();
      doc.set("tags", List.of("b", "c"));
      doc.save();
      doc.set("tags", List.of("c", "d"));
      doc.save();
    });

    // Assert on the INDEX content directly (a CONTAINS query could be answered by a full scan, hiding a stale index).
    for (final String gone : new String[] { "a", "b" })
      assertThat(lookupInTagsIndex(gone)).as("removed list item '" + gone + "' must not survive in the BY ITEM index")
          .isEmpty();
    for (final String kept : new String[] { "c", "d" })
      assertThat(lookupInTagsIndex(kept)).as("list item '" + kept + "' must resolve to the record")
          .containsExactly(rid);
  }

  @Test
  void inPlaceListMutationBetweenSavesUpdatesIndex() {
    database.getSchema().createDocumentType(TYPE_NAME).createProperty("tags", java.util.List.class);
    database.command("sql", "CREATE INDEX ON " + TYPE_NAME + " (tags BY ITEM) NOTUNIQUE");

    final MutableDocument[] holder = new MutableDocument[1];
    database.transaction(() -> holder[0] = database.newDocument(TYPE_NAME)
        .set("tags", new ArrayList<>(List.of("a"))).save());
    final String rid = holder[0].getIdentity().toString();

    // Mutate the SAME list instance in place between two saves of the same tx. The per-RID snapshot must be a
    // COPY of the indexed value: if it aliases the live list, the second diff compares the list against itself,
    // sees no change and leaves the index stale ('a' resurrected, 'c' missing).
    database.transaction(() -> {
      final MutableDocument doc = holder[0].modify();
      final List<String> tags = (List<String>) doc.get("tags");
      tags.add("b");
      doc.set("tags", tags);
      doc.save();
      tags.remove("a");
      tags.add("c");
      doc.set("tags", tags);
      doc.save();
    });

    // Assert on the INDEX content directly (a CONTAINS query could be answered by a full scan, hiding a stale index).
    assertThat(lookupInTagsIndex("a"))
        .as("item 'a' was removed in-place before the second save and must not survive in the index").isEmpty();
    for (final String kept : new String[] { "b", "c" })
      assertThat(lookupInTagsIndex(kept)).as("list item '" + kept + "' must resolve to the record")
          .containsExactly(rid);
  }

  private List<String> lookupInTagsIndex(final String value) {
    final List<String> rids = new ArrayList<>();
    for (final Index index : database.getSchema().getIndexes())
      if (index instanceof TypeIndex ti && TYPE_NAME.equals(ti.getTypeName())) {
        final IndexCursor cursor = ti.get(new Object[] { value });
        while (cursor.hasNext())
          rids.add(cursor.next().getIdentity().toString());
      }
    return rids;
  }

  @Test
  void deleteAfterUpdateInSameTransactionLeavesNoEntry() {
    createSchema(true);

    final MutableDocument[] holder = new MutableDocument[1];
    database.transaction(() -> holder[0] = database.newDocument(TYPE_NAME).set("email", "orig").save());

    // Update then delete the same record inside one tx: no key may survive and the per-RID snapshot must not
    // linger for the deleted record.
    database.transaction(() -> {
      final MutableDocument doc = holder[0].modify();
      doc.set("email", "mid");
      doc.save();
      doc.delete();
    });

    for (final String gone : new String[] { "orig", "mid" })
      assertThat(database.query("sql", "SELECT FROM " + TYPE_NAME + " WHERE email = '" + gone + "'").hasNext())
          .as("no index entry may survive for '" + gone + "' after in-tx update+delete").isFalse();

    // The unique constraint must be fully released for both values.
    database.transaction(() -> {
      database.newDocument(TYPE_NAME).set("email", "orig").save();
      database.newDocument(TYPE_NAME).set("email", "mid").save();
    });
  }

  /*
   * Issue #11751: a property assigned after the last {@code save()} of a record and before the commit is written with the record (the
   * commit serializes the very instance it queued) but was not indexed, because the index follows the {@code save()} that queued its
   * changes and the commit flush of the deferred update does not index again (#8983). The record then disagreed with its index:
   * {@code WHERE k = 1} found a row whose k is 2, {@code WHERE k = 2} found nothing, a UNIQUE index never saw the key the record ended
   * with, and {@code CHECK DATABASE} (#11734) reported a stale and a missing entry.
   * <p>
   * Every assertion on an index reads the index itself: a query could be answered by a scan and hide a stale entry.
   */
  private static final String[] ALL_KINDS    = { "NOTUNIQUE", "NOTUNIQUE_HASH", "UNIQUE", "UNIQUE_HASH" };

  private static final String[] UNIQUE_KINDS = { "UNIQUE", "UNIQUE_HASH" };

  private String create(final String prefix, final String kind) {
    final String type = prefix + "_" + kind;
    database.command("sql", "CREATE DOCUMENT TYPE " + type);
    database.command("sql", "CREATE PROPERTY " + type + ".k INTEGER");
    database.command("sql", "CREATE INDEX ON " + type + " (k) " + kind);
    return type;
  }

  private List<String> lookup(final String type, final Object... key) {
    final List<String> rids = new ArrayList<>();
    final IndexCursor cursor = database.getSchema().getType(type).getPolymorphicIndexByProperties("k").get(key);
    while (cursor.hasNext())
      rids.add(cursor.next().getIdentity().toString());
    return rids;
  }

  private long countEntries(final String type) {
    return database.getSchema().getType(type).getPolymorphicIndexByProperties("k").countEntries();
  }

  private RID insert(final String type, final int k) {
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument(type).set("k", k).save().getIdentity());
    return rid[0];
  }

  private MutableDocument load(final RID rid) {
    return database.lookupByRID(rid, true).asDocument().modify();
  }

  private void assertCheckDatabaseFindsNoIndexDisagreement() {
    try (final ResultSet rs = database.command("sql", "CHECK DATABASE")) {
      final Result check = rs.next();
      assertThat(check.<Long>getProperty("staleIndexEntries")).isZero();
      assertThat(check.<Long>getProperty("missingIndexEntries")).isZero();
    }
  }

  // Regression: #11751
  @Test
  void keyAssignedAfterTheLastSaveIsIndexed() {
    for (final String kind : ALL_KINDS) {
      final String t = create("A", kind);
      final RID rid = insert(t, 0);

      database.transaction(() -> {
        final MutableDocument d = load(rid);
        d.set("k", 1).save();
        d.set("k", 2);
      });

      assertThat(lookup(t, 2)).as(kind).containsExactly(rid.toString());
      assertThat(lookup(t, 1)).as(kind).isEmpty();
      assertThat(lookup(t, 0)).as(kind).isEmpty();
      assertThat(countEntries(t)).as(kind).isEqualTo(1);
      assertThat(load(rid).getInteger("k")).as(kind).isEqualTo(2);
    }
    assertCheckDatabaseFindsNoIndexDisagreement();
  }

  // Regression: #11751
  @Test
  void keyAssignedAfterTheOnlySaveOfTheTransactionIsIndexed() {
    // the saved value is the committed one here: the diff source is the committed buffer, not a snapshot of an earlier index change
    for (final String kind : ALL_KINDS) {
      final String t = create("O", kind);
      final RID rid = insert(t, 0);

      database.transaction(() -> {
        final MutableDocument d = load(rid);
        d.set("k", 0).save();
        d.set("k", 7);
      });

      assertThat(lookup(t, 7)).as(kind).containsExactly(rid.toString());
      assertThat(lookup(t, 0)).as(kind).isEmpty();
      assertThat(countEntries(t)).as(kind).isEqualTo(1);
    }
    assertCheckDatabaseFindsNoIndexDisagreement();
  }

  // Regression: #11751
  @Test
  void lastOfSeveralAssignmentsAfterTheSaveIsTheIndexedOne() {
    for (final String kind : ALL_KINDS) {
      final String t = create("M", kind);
      final RID rid = insert(t, 0);

      database.transaction(() -> {
        final MutableDocument d = load(rid);
        d.set("k", 1).save();
        d.set("k", 2);
        d.set("k", 3);
      });

      assertThat(lookup(t, 3)).as(kind).containsExactly(rid.toString());
      for (final int gone : new int[] { 0, 1, 2 })
        assertThat(lookup(t, gone)).as(kind + " k=" + gone).isEmpty();
      assertThat(countEntries(t)).as(kind).isEqualTo(1);
    }
    assertCheckDatabaseFindsNoIndexDisagreement();
  }

  // Regression: #11751
  @Test
  void assignmentBackToTheSavedValueLeavesTheIndexAlone() {
    for (final String kind : ALL_KINDS) {
      final String t = create("B", kind);
      final RID rid = insert(t, 0);

      database.transaction(() -> {
        final MutableDocument d = load(rid);
        d.set("k", 1).save();
        d.set("k", 2);
        d.set("k", 1);
      });

      assertThat(lookup(t, 1)).as(kind).containsExactly(rid.toString());
      assertThat(lookup(t, 2)).as(kind).isEmpty();
      assertThat(lookup(t, 0)).as(kind).isEmpty();
      assertThat(countEntries(t)).as(kind).isEqualTo(1);
    }
    assertCheckDatabaseFindsNoIndexDisagreement();
  }

  // Regression: #11751
  @Test
  void recordCreatedAndSavedAgainInTheTransactionIsIndexedWithItsLastKey() {
    for (final String kind : ALL_KINDS) {
      final String t = create("N", kind);
      final RID[] rid = new RID[1];

      database.transaction(() -> {
        final MutableDocument d = database.newDocument(t).set("k", 0).save();
        rid[0] = d.getIdentity();
        d.set("k", 1).save();
        d.set("k", 2);
      });

      assertThat(lookup(t, 2)).as(kind).containsExactly(rid[0].toString());
      assertThat(lookup(t, 1)).as(kind).isEmpty();
      assertThat(lookup(t, 0)).as(kind).isEmpty();
      assertThat(countEntries(t)).as(kind).isEqualTo(1);
    }
    assertCheckDatabaseFindsNoIndexDisagreement();
  }

  // Regression: #11751
  @Test
  void uniqueIndexRefusesAKeyAssignedAfterTheSaveThatAnotherRecordHolds() {
    for (final String kind : UNIQUE_KINDS) {
      final String t = create("D", kind);
      final RID first = insert(t, 1);
      final RID second = insert(t, 2);

      assertThatThrownBy(() -> database.transaction(() -> {
        final MutableDocument d = load(first);
        d.set("k", 3).save();
        d.set("k", 2);
      })).as(kind).isInstanceOf(DuplicatedKeyException.class);

      // the transaction was rolled back: both records and both entries are as they were
      assertThat(load(first).getInteger("k")).as(kind).isEqualTo(1);
      assertThat(load(second).getInteger("k")).as(kind).isEqualTo(2);
      assertThat(lookup(t, 1)).as(kind).containsExactly(first.toString());
      assertThat(lookup(t, 2)).as(kind).containsExactly(second.toString());
      assertThat(lookup(t, 3)).as(kind).isEmpty();
      assertThat(countEntries(t)).as(kind).isEqualTo(2);
    }
    assertCheckDatabaseFindsNoIndexDisagreement();
  }

  // Regression: #11751
  @Test
  void uniqueIndexAcceptsAKeyAssignedAfterTheSaveThatAnotherRecordLetGoInTheSameTransaction() {
    for (final String kind : UNIQUE_KINDS) {
      final String t = create("F", kind);
      final RID first = insert(t, 1);
      final RID second = insert(t, 2);

      database.transaction(() -> {
        final MutableDocument a = load(first);
        a.set("k", 3).save();
        a.set("k", 2);
        load(second).set("k", 5).save();
      });

      assertThat(lookup(t, 2)).as(kind).containsExactly(first.toString());
      assertThat(lookup(t, 5)).as(kind).containsExactly(second.toString());
      assertThat(lookup(t, 1)).as(kind).isEmpty();
      assertThat(lookup(t, 3)).as(kind).isEmpty();
      assertThat(countEntries(t)).as(kind).isEqualTo(2);
    }
    assertCheckDatabaseFindsNoIndexDisagreement();
  }

  // Regression: #11751
  @Test
  void everyRecordOfABatchIsIndexedWithItsLastKey() {
    final String t = create("W", "UNIQUE");
    final int total = 200;
    final RID[] rids = new RID[total];
    database.transaction(() -> {
      for (int i = 0; i < total; i++)
        rids[i] = database.newDocument(t).set("k", i).save().getIdentity();
    });

    // even records are moved after their save, odd ones are saved only: both kinds share the transaction
    database.transaction(() -> {
      for (int i = 0; i < total; i++) {
        final MutableDocument d = load(rids[i]);
        d.set("k", i + 1000).save();
        if (i % 2 == 0)
          d.set("k", i + 5000);
      }
    });

    for (int i = 0; i < total; i++) {
      final int expected = i % 2 == 0 ? i + 5000 : i + 1000;
      assertThat(lookup(t, expected)).as("record " + i).containsExactly(rids[i].toString());
      assertThat(lookup(t, i)).as("old key of record " + i).isEmpty();
      if (i % 2 == 0)
        assertThat(lookup(t, i + 1000)).as("saved key of record " + i).isEmpty();
    }
    assertThat(countEntries(t)).isEqualTo(total);
    assertCheckDatabaseFindsNoIndexDisagreement();
  }

  // Regression: #11751
  @Test
  void compositeKeyFollowsAPropertyAssignedAfterTheSave() {
    database.command("sql", "CREATE DOCUMENT TYPE Person");
    database.command("sql", "CREATE PROPERTY Person.first STRING");
    database.command("sql", "CREATE PROPERTY Person.last STRING");
    database.command("sql", "CREATE INDEX ON Person (first, last) NOTUNIQUE");

    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("Person").set("first", "John").set("last", "Doe").save().getIdentity());

    database.transaction(() -> {
      final MutableDocument d = load(rid[0]);
      d.set("first", "Jane").save();
      d.set("last", "Smith");
    });

    final TypeIndex index = database.getSchema().getType("Person").getPolymorphicIndexByProperties("first", "last");
    assertThat(index.get(new Object[] { "Jane", "Smith" }).hasNext()).isTrue();
    assertThat(index.get(new Object[] { "Jane", "Doe" }).hasNext()).isFalse();
    assertThat(index.get(new Object[] { "John", "Doe" }).hasNext()).isFalse();
    assertThat(index.countEntries()).isEqualTo(1);
    assertCheckDatabaseFindsNoIndexDisagreement();
  }

  // Regression: #11751
  @Test
  void listByItemIndexFollowsAListAssignedAfterTheSave() {
    database.command("sql", "CREATE DOCUMENT TYPE Tagged");
    database.command("sql", "CREATE PROPERTY Tagged.tags LIST");
    database.command("sql", "CREATE INDEX ON Tagged (tags BY ITEM) NOTUNIQUE");

    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("Tagged").set("tags", List.of("a", "b")).save().getIdentity());

    database.transaction(() -> {
      final MutableDocument d = load(rid[0]);
      d.set("tags", List.of("b", "c")).save();
      d.set("tags", List.of("c", "d"));
    });

    final TypeIndex index = database.getSchema().getType("Tagged").getAllIndexes(true).iterator().next();
    for (final String gone : new String[] { "a", "b" })
      assertThat(index.get(new Object[] { gone }).hasNext()).as("item " + gone).isFalse();
    for (final String kept : new String[] { "c", "d" }) {
      final IndexCursor cursor = index.get(new Object[] { kept });
      assertThat(cursor.hasNext()).as("item " + kept).isTrue();
      assertThat(cursor.next().getIdentity()).as("item " + kept).isEqualTo(rid[0]);
    }
    assertCheckDatabaseFindsNoIndexDisagreement();
  }

  // Regression: #11751
  @Test
  void aPropertyNoIndexCoversIsStillWrittenWithTheRecord() {
    final String t = create("P", "NOTUNIQUE");
    final RID rid = insert(t, 0);

    database.transaction(() -> {
      final MutableDocument d = load(rid);
      d.set("k", 1).save();
      d.set("note", "after the save");
    });

    assertThat(load(rid).getString("note")).isEqualTo("after the save");
    assertThat(lookup(t, 1)).containsExactly(rid.toString());
    assertThat(countEntries(t)).isEqualTo(1);
    assertCheckDatabaseFindsNoIndexDisagreement();
  }

  // Regression: #11751
  @Test
  void recordDeletedAfterAKeyWasAssignedAfterTheSaveLeavesNoEntry() {
    for (final String kind : ALL_KINDS) {
      final String t = create("X", kind);
      final RID rid = insert(t, 0);

      database.transaction(() -> {
        final MutableDocument d = load(rid);
        d.set("k", 1).save();
        d.set("k", 2);
        d.delete();
      });

      for (final int key : new int[] { 0, 1, 2 })
        assertThat(lookup(t, key)).as(kind + " k=" + key).isEmpty();
      assertThat(countEntries(t)).as(kind).isZero();
    }
    assertCheckDatabaseFindsNoIndexDisagreement();
  }

  // Regression: #11751
  @Test
  void recordReloadedAfterTheSaveAndItsIndexAgree() {
    // reload() replaces the content by what the page holds, which is not what the save brought the index to: whichever value the
    // record ends up with, the index has to hold the same one
    for (final String kind : ALL_KINDS) {
      final String t = create("L", kind);
      final RID rid = insert(t, 0);

      database.transaction(() -> {
        final MutableDocument d = load(rid);
        d.set("k", 1).save();
        d.reload();
      });

      final int stored = load(rid).getInteger("k");
      assertThat(lookup(t, stored)).as(kind + " k=" + stored).containsExactly(rid.toString());
      assertThat(countEntries(t)).as(kind).isEqualTo(1);
    }
    assertCheckDatabaseFindsNoIndexDisagreement();
  }

  // Regression: #11751
  @Test
  void assignmentBeforeAStatementThatIsTakenBackIsStillIndexedAtTheCommit() {
    // The failed statement saves the record (which clears what is owed to the commit), and is then taken back: the record returns to
    // the content it held before the statement, an assignment no save had brought to the index, and the index to the earlier save
    database.command("sql", "CREATE DOCUMENT TYPE S");
    database.command("sql", "CREATE PROPERTY S.id INTEGER");
    database.command("sql", "CREATE PROPERTY S.k INTEGER");
    database.command("sql", "CREATE INDEX ON S (k) UNIQUE");
    database.transaction(() -> database.command("sql", "INSERT INTO S (id, k) VALUES (1, 1), (2, 2)").close());

    final RID first;
    try (final ResultSet rs = database.query("sql", "SELECT @rid AS r FROM S WHERE id = 1")) {
      first = rs.next().<RID>getProperty("r");
    }

    database.begin();
    final MutableDocument d = load(first);
    d.set("k", 10).save();
    d.set("k", 11);
    assertThatThrownBy(() -> database.command("sql", "UPDATE S SET k = 9 WHERE id <= 2").close()).isInstanceOf(
        DuplicatedKeyException.class);
    database.commit();

    final TypeIndex index = database.getSchema().getType("S").getPolymorphicIndexByProperties("k");
    assertThat(load(first).getInteger("k")).isEqualTo(11);
    assertThat(index.get(new Object[] { 11 }).next().getIdentity()).isEqualTo(first);
    for (final int gone : new int[] { 1, 9, 10 })
      assertThat(index.get(new Object[] { gone }).hasNext()).as("k=" + gone).isFalse();
    assertThat(index.countEntries()).isEqualTo(2);
    assertCheckDatabaseFindsNoIndexDisagreement();
  }

  // Regression: #11751
  @Test
  void rolledBackTransactionLeavesTheIndexAsItWas() {
    final String t = create("R", "NOTUNIQUE");
    final RID rid = insert(t, 0);

    database.begin();
    final MutableDocument d = load(rid);
    d.set("k", 1).save();
    d.set("k", 2);
    database.rollback();

    assertThat(lookup(t, 0)).containsExactly(rid.toString());
    assertThat(lookup(t, 1)).isEmpty();
    assertThat(lookup(t, 2)).isEmpty();
    assertThat(countEntries(t)).isEqualTo(1);
    assertCheckDatabaseFindsNoIndexDisagreement();
  }

  /*
   * Issue #13130: a {@code save()} that an index refuses (an {@code LSM_VECTOR} index answers a wrong dimension, a NaN or an Infinity with an
   * {@code IllegalArgumentException}; a unique index answers a duplicate inline with a {@code DuplicatedKeyException}) left the refused value
   * on the instance the transaction had queued for its commit, when that record had already been saved earlier in the same transaction. The
   * exception undid the queued index changes only, and since #11751 the commit indexes what was assigned to a record after its save, so the
   * commit met the refused value again, threw, and rolled back the whole transaction: every valid write of the caller that had handled the
   * refusal and gone on was lost with it.
   * <p>
   * A record not saved earlier in the transaction was clean already (it is taken out of the queue by the refusal), and so is a SQL statement
   * (its savepoint takes it back). What this pins is the direct API on a record the transaction holds queued: the refused save leaves its
   * indexed properties as the last save the indexes accepted left them, so the commit has nothing to re-index and the record stored is the one
   * the indexes describe.
   */
  private static final String TYPE = "C";

  private enum Reach {
    /** What any Java caller does: the transaction answers its own instance. */
    LOOKUP,
    /** What the gRPC upsert does: the row of a query, taken to its document. */
    SELECT
  }

  private enum Refusal {
    NAN(new float[] { Float.NaN, 0, 0, 1 }),
    INFINITY(new float[] { Float.POSITIVE_INFINITY, 0, 0, 1 }),
    WRONG_DIMENSION(new float[] { 1, 2, 3 });

    final float[] vector;

    Refusal(final float[] vector) {
      this.vector = vector;
    }
  }

  static Stream<Arguments> everyShape() {
    final Stream.Builder<Arguments> shapes = Stream.builder();
    for (final Reach reach : Reach.values())
      for (final Refusal refusal : Refusal.values())
        shapes.add(Arguments.of(reach, refusal));
    return shapes.build();
  }

  private void createVectorType(final String type, final boolean scalarIndexed) {
    database.getSchema().buildVertexType().withName(type).withTotalBuckets(1).create().createProperty("embedding", Type.ARRAY_OF_FLOATS);
    database.getSchema().getType(type).createProperty("ext", Type.INTEGER);
    if (scalarIndexed)
      database.command("sql", "CREATE INDEX ON " + type + " (ext) NOTUNIQUE").close();
    database.command("sql", "CREATE INDEX ON " + type + " (embedding) LSM_VECTOR METADATA {dimensions: 4, similarity: 'EUCLIDEAN'}").close();
  }

  private RID insertSeed(final String type) {
    final RID[] rid = new RID[1];
    database.transaction(
        () -> rid[0] = database.newVertex(type).set("ext", 0).set("embedding", new float[] { 0, 1, 2, 3 }).save().getIdentity());
    return rid[0];
  }

  private MutableDocument reach(final Reach how, final String type, final RID rid) {
    if (how == Reach.LOOKUP)
      return database.lookupByRID(rid, true).asDocument().modify();
    try (final ResultSet rs = database.query("sql", "SELECT FROM " + type + " WHERE ext < 100")) {
      return rs.next().getElement().get().asDocument().modify();
    }
  }

  private void insertRefusedSave(final String type, final int ext, final float... embedding) {
    database.newVertex(type).set("ext", ext).set("embedding", embedding).save();
  }

  private long countWithExt(final String type, final int from, final int to) {
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM " + type + " WHERE ext >= " + from + " AND ext <= " + to)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  private float[] committedEmbedding(final RID rid) {
    return (float[]) database.lookupByRID(rid, true).asDocument().get("embedding");
  }

  /** The index itself, never a scan: the RIDs the vector index returns for the nearest vector of {@code query}. */
  private List<RID> nearest(final String type, final float[] query, final int k) {
    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName(type + "[embedding]");
    final List<RID> rids = new ArrayList<>();
    for (final IndexInternal bucketIndex : typeIndex.getIndexesOnBuckets())
      for (final Pair<RID, Float> neighbour : ((LSMVectorIndex) bucketIndex).findNeighborsFromVector(query, k))
        rids.add(neighbour.getFirst());
    return rids;
  }

  private long activeVectors(final String type) {
    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName(type + "[embedding]");
    long total = 0;
    for (final IndexInternal bucketIndex : typeIndex.getIndexesOnBuckets())
      total += ((LSMVectorIndex) bucketIndex).getStats().get("activeVectors");
    return total;
  }

  // Regression: #13130
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("everyShape")
  void aRefusedVectorLeavesTheRecordAsItsLastAcceptedSaveAndTheTransactionCommits(final Reach how, final Refusal refusal) {
    createVectorType(TYPE, false);
    final RID rid = insertSeed(TYPE);

    database.begin();
    insertRefusedSave(TYPE, 100, 1, 1, 1, 1);
    reach(how, TYPE, rid).set("embedding", new float[] { 9, 9, 9, 9 }).save();

    assertThatThrownBy(() -> reach(how, TYPE, rid).set("embedding", refusal.vector).save()).isInstanceOf(IllegalArgumentException.class);

    insertRefusedSave(TYPE, 101, 2, 2, 2, 2);
    database.commit();

    assertThat(countWithExt(TYPE, 100, 101)).as("the valid inserts of the transaction are stored").isEqualTo(2);
    assertThat(committedEmbedding(rid)).as("the committed embedding is the last one the index accepted").containsExactly(9, 9, 9, 9);
    assertThat(nearest(TYPE, new float[] { 9, 9, 9, 9 }, 1)).containsExactly(rid);
    assertThat(nearest(TYPE, new float[] { 0, 1, 2, 3 }, 1)).as("the committed vector it replaced is gone").doesNotContain(rid);
    assertThat(activeVectors(TYPE)).isEqualTo(3);
  }

  // Regression: #13130
  @ParameterizedTest(name = "{0}")
  @MethodSource("reachShapes")
  void aRefusedSaveAfterASaveThatChangedNoIndexedPropertyKeepsTheCommittedVector(final Reach how) {
    // no snapshot of an indexed state was taken (nothing indexed changed): the baseline is the committed buffer
    createVectorType(TYPE, false);
    final RID rid = insertSeed(TYPE);

    database.begin();
    reach(how, TYPE, rid).set("ext", 5).save();
    assertThatThrownBy(() -> reach(how, TYPE, rid).set("embedding", new float[] { Float.NaN, 0, 0, 1 }).save()).isInstanceOf(
        IllegalArgumentException.class);
    insertRefusedSave(TYPE, 100, 1, 1, 1, 1);
    database.commit();

    assertThat(countWithExt(TYPE, 100, 100)).isEqualTo(1);
    final Document stored = database.lookupByRID(rid, true).asDocument();
    assertThat(stored.getInteger("ext")).as("the accepted save of the other property stands").isEqualTo(5);
    assertThat((float[]) stored.get("embedding")).containsExactly(0, 1, 2, 3);
    assertThat(nearest(TYPE, new float[] { 0, 1, 2, 3 }, 1)).containsExactly(rid);
    assertThat(activeVectors(TYPE)).isEqualTo(2);
  }

  static Stream<Arguments> reachShapes() {
    return Stream.of(Arguments.of(Reach.LOOKUP), Arguments.of(Reach.SELECT));
  }

  // Regression: #13130
  @Test
  void aRefusedSaveOfARecordNotSavedBeforeInTheTransactionStaysClean() {
    // the case that was never broken: the record is taken out of the queue by the refusal
    createVectorType(TYPE, false);
    final RID rid = insertSeed(TYPE);

    database.begin();
    assertThatThrownBy(() -> reach(Reach.LOOKUP, TYPE, rid).set("embedding", new float[] { Float.NaN, 0, 0, 1 }).save()).isInstanceOf(
        IllegalArgumentException.class);
    insertRefusedSave(TYPE, 100, 1, 1, 1, 1);
    database.commit();

    assertThat(countWithExt(TYPE, 100, 100)).isEqualTo(1);
    assertThat(committedEmbedding(rid)).containsExactly(0, 1, 2, 3);
    assertThat(nearest(TYPE, new float[] { 0, 1, 2, 3 }, 1)).containsExactly(rid);
  }

  // Regression: #13130
  @Test
  void aRefusedSaveOfARecordCreatedInTheTransactionKeepsItsLastAcceptedVector() {
    // the insertRefusedSave then upsert of one key in a batch: the record is created by this transaction, updated (queued), then refused
    createVectorType(TYPE, false);

    database.begin();
    final MutableDocument created = database.newVertex(TYPE).set("ext", 100).set("embedding", new float[] { 1, 1, 1, 1 });
    created.save();
    created.set("embedding", new float[] { 9, 9, 9, 9 }).save();
    assertThatThrownBy(() -> created.set("embedding", new float[] { Float.NaN, 0, 0, 1 }).save()).isInstanceOf(IllegalArgumentException.class);
    insertRefusedSave(TYPE, 101, 2, 2, 2, 2);
    database.commit();

    assertThat(countWithExt(TYPE, 100, 101)).isEqualTo(2);
    assertThat(committedEmbedding(created.getIdentity())).containsExactly(9, 9, 9, 9);
    assertThat(nearest(TYPE, new float[] { 9, 9, 9, 9 }, 1)).containsExactly(created.getIdentity());
    assertThat(activeVectors(TYPE)).isEqualTo(2);
  }

  // Regression: #13130
  @Test
  void aRefusedSaveRightAfterTheCreateOfTheRecordInTheTransactionStoresTheCreatedVector() {
    createVectorType(TYPE, false);

    database.begin();
    final MutableDocument created = database.newVertex(TYPE).set("ext", 100).set("embedding", new float[] { 1, 1, 1, 1 });
    created.save();
    assertThatThrownBy(() -> created.set("embedding", new float[] { Float.NaN, 0, 0, 1 }).save()).isInstanceOf(IllegalArgumentException.class);
    insertRefusedSave(TYPE, 101, 2, 2, 2, 2);
    database.commit();

    assertThat(countWithExt(TYPE, 100, 101)).isEqualTo(2);
    assertThat(committedEmbedding(created.getIdentity())).containsExactly(1, 1, 1, 1);
    assertThat(nearest(TYPE, new float[] { 1, 1, 1, 1 }, 1)).containsExactly(created.getIdentity());
    assertThat(activeVectors(TYPE)).isEqualTo(2);
  }

  // Regression: #13130
  @Test
  void aValidSaveAfterTheRefusalIsWhatCommitsAndIsTheOnlyEntryTheIndexHolds() {
    createVectorType(TYPE, false);
    final RID rid = insertSeed(TYPE);

    database.begin();
    reach(Reach.LOOKUP, TYPE, rid).set("embedding", new float[] { 9, 9, 9, 9 }).save();
    assertThatThrownBy(() -> reach(Reach.LOOKUP, TYPE, rid).set("embedding", new float[] { Float.NaN, 0, 0, 1 }).save()).isInstanceOf(
        IllegalArgumentException.class);
    reach(Reach.LOOKUP, TYPE, rid).set("embedding", new float[] { 7, 7, 7, 7 }).save();
    database.commit();

    assertThat(committedEmbedding(rid)).containsExactly(7, 7, 7, 7);
    assertThat(nearest(TYPE, new float[] { 7, 7, 7, 7 }, 1)).containsExactly(rid);
    assertThat(activeVectors(TYPE)).as("one vector, the last accepted one").isEqualTo(1);
  }

  // Regression: #13130
  @Test
  void aRefusalLeavesTheEntriesOfTheOtherIndexesOfTheRecordAsTheLastAcceptedSaveLeftThem() {
    // ext is indexed too: the refused save changed it along with the embedding, and both go back
    createVectorType(TYPE, true);
    final RID rid = insertSeed(TYPE);

    database.begin();
    reach(Reach.LOOKUP, TYPE, rid).set("ext", 1).save();
    assertThatThrownBy(
        () -> reach(Reach.LOOKUP, TYPE, rid).set("ext", 2).set("embedding", new float[] { Float.NaN, 0, 0, 1 }).save()).isInstanceOf(
        IllegalArgumentException.class);
    insertRefusedSave(TYPE, 100, 1, 1, 1, 1);
    database.commit();

    assertThat(database.lookupByRID(rid, true).asDocument().getInteger("ext")).isEqualTo(1);
    final Index ext = database.getSchema().getType(TYPE).getPolymorphicIndexByProperties("ext");
    assertThat(ext.get(new Object[] { 1 }).next().getIdentity()).isEqualTo(rid);
    assertThat(ext.get(new Object[] { 2 }).hasNext()).as("the refused key is not indexed").isFalse();
    assertThat(ext.get(new Object[] { 0 }).hasNext()).as("the key the first save replaced is not indexed").isFalse();
    assertThat(countWithExt(TYPE, 100, 100)).isEqualTo(1);
  }

  // Regression: #13130
  @Test
  void aDuplicateRefusedInlineByAUniqueIndexLeavesTheQueuedRecordWithItsKey() {
    // not a vector: the same save path of any index that refuses an update of a queued record, here a unique key another record of
    // the transaction holds (checked inline, against the keys the transaction queued)
    database.getSchema().createDocumentType("Keyed").createProperty("name", Type.STRING);
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "Keyed", "name");

    database.begin();
    database.newDocument("Keyed").set("name", "a").set("row", 1).save();
    final MutableDocument mb = database.newDocument("Keyed").set("name", "b").set("row", 2);
    mb.save();
    mb.set("row", 20).save();
    mb.set("name", "a");
    assertThatThrownBy(mb::save).isInstanceOf(DuplicatedKeyException.class);
    // the caller goes on without putting the key back
    database.newDocument("Keyed").set("name", "c").set("row", 3).save();
    database.commit();

    assertThat(database.countType("Keyed", false)).isEqualTo(3);
    final Index byName = database.getSchema().getType("Keyed").getPolymorphicIndexByProperties("name");
    assertThat(byName.get(new Object[] { "b" }).next().asDocument().getInteger("row")).isEqualTo(20);
    assertThat(byName.get(new Object[] { "a" }).next().asDocument().getInteger("row")).isEqualTo(1);
    assertThat(byName.get(new Object[] { "c" }).hasNext()).isTrue();
  }

  // Regression: #13130
  @Test
  void aPrimaryKeyChangeRefusedByAPartitionedTypeLeavesTheQueuedRecordWithItsKey() {
    database.getSchema().createDocumentType("Partitioned", 3).createProperty("id", Type.INTEGER);
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "Partitioned", "id");
    database.getSchema().getType("Partitioned").setBucketSelectionStrategy("partitioned('id')");
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("Partitioned").set("id", 1).set("note", "x").save().getIdentity());

    database.begin();
    final MutableDocument d = database.lookupByRID(rid[0], true).asDocument().modify();
    d.set("note", "y").save();
    d.set("id", 2);
    assertThatThrownBy(d::save).hasMessageContaining("partitioned");
    database.newDocument("Partitioned").set("id", 7).save();
    database.commit();

    assertThat(database.countType("Partitioned", false)).isEqualTo(2);
    final Document stored = database.lookupByRID(rid[0], true).asDocument();
    assertThat(stored.getInteger("id")).isEqualTo(1);
    assertThat(stored.getString("note")).isEqualTo("y");
    final Index byId = database.getSchema().getType("Partitioned").getPolymorphicIndexByProperties("id");
    assertThat(byId.get(new Object[] { 1 }).next().getIdentity()).isEqualTo(rid[0]);
    assertThat(byId.get(new Object[] { 2 }).hasNext()).isFalse();
  }

  // Regression: #13130
  @Test
  void aRefusedSaveOfAnIndexedValueThatCannotBePutBackRefusesTheCommitInsteadOfStoringItSilently() {
    // The indexed value is a nested path of a map, which the snapshot of the indexed state holds resolved (a.k) and not as the map it
    // lives in: there is nothing to put back, so the transaction is refused its commit, as for a statement that cannot be taken back
    database.getSchema().createDocumentType("Nested").createProperty("a", Type.MAP);
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "Nested", "a.k");

    final RID[] rid = new RID[2];
    database.begin();
    rid[0] = database.newDocument("Nested").set("a", Map.of("k", 1)).save().getIdentity();
    rid[1] = database.newDocument("Nested").set("a", Map.of("k", 2)).save().getIdentity();
    final MutableDocument second = database.lookupByRID(rid[1], true).asDocument().modify();
    second.set("a", Map.of("k", 3)).save();
    second.set("a", Map.of("k", 1));
    assertThatThrownBy(second::save).isInstanceOf(DuplicatedKeyException.class);

    assertThatThrownBy(database::commit).isInstanceOf(TransactionException.class).hasMessageContaining("index refused");
    database.rollback();
    assertThat(database.countType("Nested", false)).as("nothing of the refused transaction is durable").isZero();
  }
}
