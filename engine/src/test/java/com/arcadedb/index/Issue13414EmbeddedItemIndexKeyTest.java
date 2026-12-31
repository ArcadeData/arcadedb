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
import com.arcadedb.database.EmbeddedDocument;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.MutableEmbeddedDocument;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * A {@code BY ITEM} index over a LIST of embedded documents is keyed by the text of each item (issue #13414). That text used to
 * be the item's {@code toString()}, which depends on the Java class holding it: {@code @Emb[x=0]} for the mutable document the
 * insert keys, {@code [x=0]} for the document read back from the stored record. Every path that derives the keys from the
 * stored record (the integrity check, the removal of the old keys of an update, a delete) missed the entries the insert wrote.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13414EmbeddedItemIndexKeyTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE DOCUMENT TYPE Emb");
    database.command("sql", "CREATE DOCUMENT TYPE L");
    database.command("sql", "CREATE PROPERTY L.items LIST OF Emb");
  }

  @Test
  void checkDatabaseFindsTheEntriesTheInsertWrote() {
    database.command("sql", "CREATE INDEX ON L (items BY ITEM) NOTUNIQUE");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO L SET items = [{'@type':'Emb','x':0}]");
      database.command("sql", "INSERT INTO L SET items = [{'@type':'Emb','x':1}]");
      database.command("sql", "INSERT INTO L SET items = [{'@type':'Emb','x':2}]");
    });

    assertCheckDatabaseIsClean();
    assertThat(index().countEntries()).isEqualTo(3);
  }

  @Test
  void nestedValuesOfAnItemAreKeyedAlikeWhetherTheItemIsMutableOrStored() {
    database.command("sql", "CREATE INDEX ON L (items BY ITEM) NOTUNIQUE");
    database.transaction(() -> database.command("sql",
        "INSERT INTO L SET items = [{'@type':'Emb','x':0,'tags':['a','b'],'m':{'k':1},'sub':{'@type':'Emb','y':[1,2]}}]"));

    assertCheckDatabaseIsClean();
    assertThat(index().countEntries()).isEqualTo(1);

    // an update that keeps the item reads it back from the stored record: its key does not move
    database.transaction(() -> database.command("sql", "UPDATE L SET other = 1"));
    assertCheckDatabaseIsClean();
    assertThat(index().countEntries()).isEqualTo(1);

    // an update that rewrites the item in place keys the mutable copy of the stored item
    database.transaction(() -> {
      final Document stored = database.query("sql", "SELECT FROM L").next().toElement();
      final MutableDocument modified = stored.modify();
      final List<Object> items = new ArrayList<>((List<?>) modified.get("items"));
      final EmbeddedDocument first = (EmbeddedDocument) items.getFirst();
      final MutableEmbeddedDocument copy = (MutableEmbeddedDocument) first.modify();
      copy.set("x", 7);
      items.set(0, copy);
      modified.set("items", items);
      modified.save();
    });
    assertCheckDatabaseIsClean();
    assertThat(index().countEntries()).isEqualTo(1);
  }

  @Test
  void textOfARecordIsTheSameForTheMutableAndTheStoredDocument() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.transaction(() -> {
      final MutableDocument saved = database.newDocument("T").set("name", "a").save();
      final Document stored = database.lookupByRID(saved.getIdentity(), true).asDocument();
      assertThat(Type.convert(database, saved, String.class)).isEqualTo(saved.getIdentity().toString());
      assertThat(Type.convert(database, stored, String.class)).isEqualTo(saved.getIdentity().toString());

      final MutableDocument owner = database.newDocument("L");
      final MutableEmbeddedDocument item = owner.newEmbeddedDocument("Emb", "e");
      item.set("x", 0);
      item.set("tags", List.of("a", "b"));
      assertThat(Type.convert(database, item, String.class)).isEqualTo("@Emb[x=0,tags=[a, b]]");
      assertThat(Type.convert(database, List.of(item, saved), String.class))
          .isEqualTo("[@Emb[x=0,tags=[a, b]], " + saved.getIdentity() + "]");

      owner.save();
      final Document storedOwner = database.lookupByRID(owner.getIdentity(), true).asDocument();
      assertThat(Type.convert(database, storedOwner.get("e"), String.class)).isEqualTo("@Emb[x=0,tags=[a, b]]");
    });
  }

  @Test
  void recordItemsAreKeyedByTheirIdentity() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE DOCUMENT TYPE R");
    database.command("sql", "CREATE PROPERTY R.refs LIST");
    database.command("sql", "CREATE INDEX ON R (refs BY ITEM) NOTUNIQUE");
    database.transaction(() -> {
      final MutableDocument target = database.newDocument("T").set("name", "a").save();
      database.newDocument("R").set("refs", new ArrayList<>(List.of(target))).save();
    });
    assertCheckDatabaseIsClean();
    assertThat(index("R").countEntries()).isEqualTo(1);

    database.transaction(() -> database.command("sql", "DELETE FROM R"));
    assertCheckDatabaseIsClean();
    assertThat(index("R").countEntries()).isEqualTo(0);
  }

  @Test
  void updateAndDeleteLeaveNoEntryBehind() {
    database.command("sql", "CREATE INDEX ON L (items BY ITEM) NOTUNIQUE");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO L SET id = 1, items = [{'@type':'Emb','x':0}, {'@type':'Emb','x':1}]");
      database.command("sql", "INSERT INTO L SET id = 2, items = [{'@type':'Emb','x':2}]");
    });

    // replaces the whole list
    database.transaction(() -> database.command("sql", "UPDATE L SET items = [{'@type':'Emb','x':5}] WHERE id = 1"));
    assertCheckDatabaseIsClean();
    assertThat(index().countEntries()).isEqualTo(2);

    // changes one item in place and keeps the other
    database.transaction(() -> database.command("sql", "UPDATE L SET items = items || [{'@type':'Emb','x':6}] WHERE id = 1"));
    assertCheckDatabaseIsClean();
    assertThat(index().countEntries()).isEqualTo(3);

    // updates another property: the keys do not move
    database.transaction(() -> database.command("sql", "UPDATE L SET other = 'z' WHERE id = 2"));
    assertCheckDatabaseIsClean();
    assertThat(index().countEntries()).isEqualTo(3);

    database.transaction(() -> database.command("sql", "DELETE FROM L WHERE id = 1"));
    assertCheckDatabaseIsClean();
    assertThat(index().countEntries()).isEqualTo(1);

    database.transaction(() -> database.command("sql", "DELETE FROM L"));
    assertCheckDatabaseIsClean();
    assertThat(index().countEntries()).isEqualTo(0);
  }

  @Test
  void uniqueItemCanBeInsertedAgainAfterItsRecordIsDeleted() {
    database.command("sql", "CREATE INDEX ON L (items BY ITEM) UNIQUE");
    database.transaction(() -> database.command("sql", "INSERT INTO L SET items = [{'@type':'Emb','x':0}]"));

    // the same item in another record is a duplicate
    assertThatCode(() -> database.transaction(() -> database.command("sql", "INSERT INTO L SET items = [{'@type':'Emb','x':0}]")))
        .isInstanceOf(DuplicatedKeyException.class);

    database.transaction(() -> database.command("sql", "DELETE FROM L"));
    assertThat(index().countEntries()).isEqualTo(0);

    assertThatCode(() -> database.transaction(() -> database.command("sql", "INSERT INTO L SET items = [{'@type':'Emb','x':0}]")))
        .doesNotThrowAnyException();
    assertCheckDatabaseIsClean();
  }

  @Test
  void rebuildKeepsTheKeysTheInsertWrote() {
    database.command("sql", "CREATE INDEX ON L (items BY ITEM) NOTUNIQUE");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO L SET items = [{'@type':'Emb','x':0}]");
      database.command("sql", "INSERT INTO L SET items = [{'@type':'Emb','x':1}]");
    });
    database.command("sql", "REBUILD INDEX *").close();
    assertCheckDatabaseIsClean();
    assertThat(index().countEntries()).isEqualTo(2);
  }

  @Test
  void containsLookupAnswersTheRowsOfAScan() {
    database.command("sql", "CREATE DOCUMENT TYPE N");
    database.command("sql", "CREATE PROPERTY N.items LIST OF Emb");
    database.command("sql", "CREATE INDEX ON L (items BY ITEM) NOTUNIQUE");
    database.transaction(() -> {
      for (final String type : new String[] { "L", "N" }) {
        database.command("sql", "INSERT INTO " + type + " SET id = 0, items = [{'@type':'Emb','x':0}]");
        database.command("sql", "INSERT INTO " + type + " SET id = 1, items = [{'@type':'Emb','x':1}, {'@type':'Emb','x':2}]");
      }
    });

    for (final String condition : new String[] { "items CONTAINS (x = 1)", "items CONTAINS {'@type':'Emb','x':1}",
        "items CONTAINS {'x':1}", "items CONTAINSANY [{'@type':'Emb','x':2}]" }) {
      final Set<Object> indexed = ids("SELECT id FROM L WHERE " + condition);
      final Set<Object> scanned = ids("SELECT id FROM N WHERE " + condition);
      assertThat(indexed).as(condition).isEqualTo(scanned);
    }
    assertThat(ids("SELECT id FROM L WHERE items CONTAINS (x = 1)")).containsExactly(1);
  }

  @Test
  void linkItemLookupFindsTheRecordInsertedWithTheJavaApi() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE DOCUMENT TYPE R");
    database.command("sql", "CREATE PROPERTY R.refs LIST");
    database.command("sql", "CREATE INDEX ON R (refs BY ITEM) NOTUNIQUE");
    final MutableDocument[] target = new MutableDocument[1];
    database.transaction(() -> {
      target[0] = database.newDocument("T").set("name", "a").save();
      database.newDocument("R").set("id", 1).set("refs", new ArrayList<>(List.of(target[0]))).save();
    });

    // a change of the linked record does not move the key of the entry that links it
    database.transaction(() -> target[0].modify().set("name", "b").save());
    assertCheckDatabaseIsClean();

    assertThat(ids("SELECT id FROM R WHERE refs CONTAINS " + target[0].getIdentity())).containsExactly(1);
  }

  private Set<Object> ids(final String query) {
    final Set<Object> ids = new HashSet<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext())
        ids.add(rs.next().getProperty("id"));
    }
    return ids;
  }

  private TypeIndex index() {
    return index("L");
  }

  private TypeIndex index(final String typeName) {
    final Collection<TypeIndex> indexes = database.getSchema().getType(typeName).getAllIndexes(false);
    assertThat(indexes).hasSize(1);
    return indexes.iterator().next();
  }

  private void assertCheckDatabaseIsClean() {
    final List<Object> warnings = new ArrayList<>();
    try (final ResultSet rs = database.command("sql", "CHECK DATABASE")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final Collection<?> rowWarnings = row.getProperty("warnings");
        if (rowWarnings != null)
          warnings.addAll(rowWarnings);
      }
    }
    assertThat(warnings).isEmpty();
  }
}
