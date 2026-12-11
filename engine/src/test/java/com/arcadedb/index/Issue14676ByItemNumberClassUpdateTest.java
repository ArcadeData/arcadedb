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
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.index.lsm.LegacyKeyIndexes;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14676: a BY ITEM / BY VALUE index over items of no declared type stores 1.0, 1, 1L and '1' as one key, and an update
 * diffed the old and the new items with Java equals(). An update from [1.0, 1] to [2, 1] removed the "gone" 1.0, which is the
 * entry the surviving 1 shares, and did not add the "new" 1: the record left the index under that key, and a UNIQUE index
 * accepted a second record with it.
 */
public class Issue14676ByItemNumberClassUpdateTest extends TestHelper {

  @Test
  void itemThatStaysKeepsItsEntryWhenTheOldListHeldItInAnotherClass() {
    createType("T", "l LIST", "l BY ITEM", "NOTUNIQUE");
    final RID doubleAndInt = insert("T", "l", new ArrayList<>(List.of(1.0d, 1)));
    final RID longAndInt = insert("T", "l", new ArrayList<>(List.of(1L, 1)));
    final RID stringAndInt = insert("T", "l", new ArrayList<>(List.of("1", 1)));

    update(doubleAndInt, "l", new ArrayList<>(List.of(2, 1)));
    update(longAndInt, "l", new ArrayList<>(List.of(1)));
    update(stringAndInt, "l", new ArrayList<>(List.of(1)));

    assertThat(lookup("T[lbyitem]", 1)).containsOnly(doubleAndInt, longAndInt, stringAndInt);
    assertThat(lookup("T[lbyitem]", 2)).containsOnly(doubleAndInt);
  }

  @Test
  void valueThatStaysKeepsItsEntryWhenTheOldMapHeldItInAnotherClass() {
    createType("M", "m MAP", "m BY VALUE", "NOTUNIQUE");
    final RID rid = insert("M", "m", Map.of("a", 5.0d, "b", 5));

    update(rid, "m", Map.of("b", 5));

    assertThat(lookup("M[mbyvalue]", 5)).containsOnly(rid);
  }

  @Test
  void longListsTakeTheHashedDiffAndKeepTheirEntries() {
    createType("LongList", "l LIST", "l BY ITEM", "NOTUNIQUE");
    // 40 x 40 tuple comparisons: past the linear probe limit, so the membership test is hashed
    final List<Object> before = new ArrayList<>();
    final List<Object> after = new ArrayList<>();
    for (int i = 0; i < 20; ++i) {
      before.add((double) i);
      before.add(i);
      after.add(i + 100);
      after.add(i);
    }
    final RID rid = insert("LongList", "l", before);

    update(rid, "l", after);

    for (int i = 0; i < 20; ++i) {
      assertThat(lookup("LongList[lbyitem]", i)).as("item " + i).containsOnly(rid);
      assertThat(lookup("LongList[lbyitem]", i + 100)).as("item " + (i + 100)).containsOnly(rid);
    }
  }

  @Test
  void uniqueIndexRefusesASecondRecordAfterTheUpdate() {
    createType("U", "l LIST", "l BY ITEM", "UNIQUE");
    final RID rid = insert("U", "l", new ArrayList<>(List.of(7.0d, 7)));

    update(rid, "l", new ArrayList<>(List.of(7)));

    assertThat(lookup("U[lbyitem]", 7)).containsOnly(rid);
    assertThatThrownBy(() -> insert("U", "l", new ArrayList<>(List.of(7)))).isInstanceOf(DuplicatedKeyException.class);
  }

  @Test
  void itemRemovedInEveryClassLeavesTheIndex() {
    createType("Gone", "l LIST", "l BY ITEM", "NOTUNIQUE");
    final RID rid = insert("Gone", "l", new ArrayList<>(List.of(1.0d, 1, 3)));

    update(rid, "l", new ArrayList<>(List.of(3)));

    assertThat(lookup("Gone[lbyitem]", 1)).isEmpty();
    assertThat(lookup("Gone[lbyitem]", 3)).containsOnly(rid);
  }

  @Test
  void caseInsensitiveItemThatStaysKeepsItsEntry() {
    createType("Ci", "l LIST", "l BY ITEM COLLATE ci", "NOTUNIQUE");
    final RID rid = insert("Ci", "l", new ArrayList<>(List.of("A", "a", "x")));

    update(rid, "l", new ArrayList<>(List.of("a")));

    assertThat(lookupOnType("Ci", "a")).containsOnly(rid);
    assertThat(lookupOnType("Ci", "A")).containsOnly(rid);
    assertThat(lookupOnType("Ci", "x")).isEmpty();
  }

  @Test
  void decimalItemThatStaysInAnotherScaleKeepsItsEntry() {
    createType("Dec", "l LIST OF DECIMAL", "l BY ITEM", "NOTUNIQUE");
    final RID rid = insert("Dec", "l", new ArrayList<>(List.of(new BigDecimal("1.10"), new BigDecimal("1.1"))));

    update(rid, "l", new ArrayList<>(List.of(new BigDecimal("2"), new BigDecimal("1.1"))));

    assertThat(lookupOnType("Dec", new BigDecimal("1.1"))).containsOnly(rid);
    assertThat(lookupOnType("Dec", new BigDecimal("2"))).containsOnly(rid);
  }

  @Test
  void decimalItemThatStaysInAnotherScaleKeepsItsEntryOnAHashIndex() {
    createType("DecHash", "l LIST OF DECIMAL", "l BY ITEM", "NOTUNIQUE_HASH");
    final RID rid = insert("DecHash", "l", new ArrayList<>(List.of(new BigDecimal("1.10"), new BigDecimal("1.1"))));

    update(rid, "l", new ArrayList<>(List.of(new BigDecimal("2"), new BigDecimal("1.1"))));

    assertThat(lookupOnType("DecHash", new BigDecimal("1.1"))).containsOnly(rid);
    assertThat(lookupOnType("DecHash", new BigDecimal("2"))).containsOnly(rid);
  }

  @Test
  void compositeKeyWithAnItemThatStaysKeepsItsEntry() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Comp");
      database.command("sql", "CREATE PROPERTY Comp.a STRING");
      database.command("sql", "CREATE PROPERTY Comp.l LIST");
      database.command("sql", "CREATE INDEX ON Comp (a, l BY ITEM) NOTUNIQUE");
    });
    final RID[] rid = new RID[1];
    database.transaction(() -> {
      final MutableDocument doc = database.newDocument("Comp");
      doc.set("a", "k");
      doc.set("l", new ArrayList<>(List.of(1.0d, 1)));
      doc.save();
      rid[0] = doc.getIdentity();
    });

    update(rid[0], "l", new ArrayList<>(List.of(2, 1)));

    assertThat(lookupOnType("Comp", "k", 1)).containsOnly(rid[0]);
    assertThat(lookupOnType("Comp", "k", 2)).containsOnly(rid[0]);
  }

  /**
   * An index written before 26.9.1 keyed the item 1.0 by its text "1.0", and a seek of the integer 1 does not look under that text.
   * An update from [1.0] to [1] has to move the entry to the canonical key, although both items are one key today: left alone, the
   * record holding 1 is not found by a seek of 1 until REBUILD INDEX.
   */
  @Test
  void classOnlyChangeMovesALegacyEntryToTheCanonicalKey() throws IOException {
    createType("Legacy", "l LIST", "l BY ITEM", "NOTUNIQUE");
    final RID rid = insert("Legacy", "l", new ArrayList<>(List.of(1.0d)));
    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName("Legacy[lbyitem]");
    database.transaction(() -> {
      for (final IndexInternal bucketIndex : typeIndex.getIndexesOnBuckets())
        if (bucketIndex.getAssociatedBucketId() == rid.getBucketId()) {
          bucketIndex.remove(new Object[] { 1.0d }, rid);
          bucketIndex.put(new Object[] { "1.0" }, new RID[] { rid });
        }
    });
    database.close();
    LegacyKeyIndexes.forgetCanonicalKeys(getDatabasePath());
    database = factory.open();
    assertThat(lookup("Legacy[lbyitem]", 1.0d)).containsOnly(rid);
    assertThat(lookup("Legacy[lbyitem]", 1)).as("the old text is found by the double only").isEmpty();

    update(rid, "l", new ArrayList<>(List.of(1)));

    assertThat(lookup("Legacy[lbyitem]", 1)).containsOnly(rid);
    assertThat(lookup("Legacy[lbyitem]", 1.0d)).containsOnly(rid);
    assertThat(indexKeys("Legacy[lbyitem]")).containsExactly("1");
  }

  private List<String> indexKeys(final String indexName) {
    final List<String> keys = new ArrayList<>();
    try (final IndexCursor cursor = ((TypeIndex) database.getSchema().getIndexByName(indexName)).iterator(true)) {
      while (cursor.hasNext()) {
        cursor.next();
        keys.add(String.valueOf(cursor.getKeys()[0]));
      }
    }
    return keys;
  }

  private List<RID> lookupOnType(final String type, final Object... key) {
    final List<RID> rids = new ArrayList<>();
    final IndexCursor cursor = database.getSchema().getType(type).getAllIndexes(false).iterator().next().get(key);
    while (cursor.hasNext())
      rids.add(cursor.next().getIdentity());
    return rids;
  }

  private void createType(final String type, final String property, final String indexedProperty, final String uniqueness) {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + "." + property);
      database.command("sql", "CREATE INDEX ON " + type + " (" + indexedProperty + ") " + uniqueness);
    });
  }

  private RID insert(final String type, final String property, final Object value) {
    final RID[] rid = new RID[1];
    database.transaction(() -> {
      final MutableDocument doc = database.newDocument(type);
      doc.set(property, value);
      doc.save();
      rid[0] = doc.getIdentity();
    });
    return rid[0];
  }

  private void update(final RID rid, final String property, final Object value) {
    database.transaction(() -> {
      final MutableDocument doc = database.lookupByRID(rid, true).asDocument().modify();
      doc.set(property, value);
      doc.save();
    });
  }

  private List<RID> lookup(final String indexName, final Object key) {
    final List<RID> rids = new ArrayList<>();
    final IndexCursor cursor = database.getSchema().getIndexByName(indexName).get(new Object[] { key });
    while (cursor.hasNext())
      rids.add(cursor.next().getIdentity());
    return rids;
  }
}
