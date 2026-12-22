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
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.TypeIndexBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15279: a type can hold its own index on properties an index of its super type covers as well, when the index was created
 * before the type was linked to the super type (creating it afterwards is refused). {@code REBUILD INDEX} of such an index on the
 * drop-and-create path (a replicated database, a kind with no in-place rebuild, a caller transaction with pending changes to the indexed
 * buckets) dropped it and then could not create it again: the create path found the index of the super type and refused the request,
 * and so did the restore of the dropped index. The type was left without its index, and without the UNIQUE constraint it carried.
 * <p>
 * The re-creation of a type's own dropped definition is decided over the type's own index only, which puts back the state the type was
 * in. The same holds for the restore of an index a failed {@code withReplaceIfIncompatible} replacement took away.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class RebuildIndexCoveredByInheritedIndexTest extends TestHelper {

  private void createHierarchy(final String baseIndex, final String subIndex) {
    database.command("sql", "CREATE DOCUMENT TYPE Base").close();
    database.command("sql", "CREATE PROPERTY Base.k INTEGER").close();
    database.command("sql", "CREATE INDEX ON Base (k) " + baseIndex).close();
    database.command("sql", "CREATE DOCUMENT TYPE Sub").close();
    database.command("sql", "CREATE PROPERTY Sub.k INTEGER").close();
    database.command("sql", "CREATE INDEX ON Sub (k) " + subIndex).close();
    database.command("sql", "ALTER TYPE Sub SUPERTYPE +Base").close();
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Base SET k = 1").close();
      database.command("sql", "INSERT INTO Sub SET k = 2").close();
      database.command("sql", "INSERT INTO Sub SET k = 3").close();
    });
  }

  /** The index of every type of the hierarchy by name, kind and uniqueness: what a rebuild must leave as it found it. */
  private List<String> indexes() {
    final List<String> names = new ArrayList<>();
    for (final String type : new String[] { "Base", "Sub" })
      for (final TypeIndex index : database.getSchema().getType(type).getAllIndexes(false))
        names.add(index.getName() + " " + index.getType() + (index.isUnique() ? " UNIQUE" : " NOTUNIQUE"));
    return names;
  }

  private TypeIndex ownIndex(final String typeName) {
    return database.getSchema().getType(typeName).getIndexByProperties("k");
  }

  private boolean indexHolds(final String typeName, final int key) {
    return ownIndex(typeName).get(new Object[] { key }).hasNext();
  }

  private long count(final String typeName) {
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM " + typeName)) {
      return rs.next().<Long>getProperty("c");
    }
  }

  private void insert(final String typeName, final int key) {
    database.transaction(() -> database.command("sql", "INSERT INTO " + typeName + " SET k = ?", key).close());
  }

  /**
   * The rebuild runs in a transaction that holds an insert into the bucket of the type, which sends it to the drop-and-create path
   * ("a transaction has pending changes to the indexed buckets"), on an embedded database.
   */
  @ParameterizedTest(name = "Base {0}, Sub {1}")
  @CsvSource({ "NOTUNIQUE,UNIQUE", "UNIQUE,NOTUNIQUE", "UNIQUE,UNIQUE", "NOTUNIQUE,NOTUNIQUE", "NOTUNIQUE,UNIQUE_HASH",
      "UNIQUE_HASH,UNIQUE" })
  void theDropAndCreateRebuildKeepsTheIndexOfTheType(final String baseIndex, final String subIndex) {
    createHierarchy(baseIndex, subIndex);
    final List<String> before = indexes();
    final TypeIndex subIndexBefore = ownIndex("Sub");

    database.transaction(() -> {
      database.command("sql", "INSERT INTO Sub SET k = 4").close();
      database.command("sql", "REBUILD INDEX `Sub[k]`").close();
    });

    assertThat(indexes()).isEqualTo(before);
    // dropped and created again, not rebuilt in place
    assertThat(ownIndex("Sub")).isNotSameAs(subIndexBefore);
    assertThat(database.getSchema().existsIndex("Sub[k]")).isTrue();

    assertThat(count("Sub")).isEqualTo(3);
    assertThat(ownIndex("Sub").countEntries()).isEqualTo(3);
    assertThat(indexHolds("Sub", 2)).isTrue();
    assertThat(indexHolds("Sub", 3)).isTrue();
    assertThat(indexHolds("Sub", 4)).isTrue();
    assertThat(ownIndex("Base").countEntries()).isEqualTo(4);

    // both indexes are maintained after the rebuild
    insert("Sub", 5);
    assertThat(indexHolds("Sub", 5)).isTrue();
    assertThat(indexHolds("Base", 5)).isTrue();

    reopenDatabase();
    assertThat(indexes()).isEqualTo(before);
    assertThat(ownIndex("Sub").countEntries()).isEqualTo(4);
  }

  /** Sub is the only one that carries the constraint, so it is its own index that refuses the duplicate after the rebuild. */
  @Test
  void theRebuiltIndexKeepsEnforcingItsConstraint() {
    createHierarchy("NOTUNIQUE", "UNIQUE");

    database.transaction(() -> {
      database.command("sql", "INSERT INTO Sub SET k = 4").close();
      database.command("sql", "REBUILD INDEX `Sub[k]`").close();
    });

    assertThat(ownIndex("Sub").isUnique()).isTrue();
    assertThatThrownBy(() -> insert("Sub", 2)).isInstanceOf(DuplicatedKeyException.class);
    assertThatThrownBy(() -> insert("Sub", 4)).isInstanceOf(DuplicatedKeyException.class);
    assertThat(count("Sub")).isEqualTo(3);
  }

  /** An explicitly named index keeps its name through the drop-and-create rebuild (issue #5791) in this shape too. */
  @Test
  void aNamedIndexKeepsItsName() {
    database.command("sql", "CREATE DOCUMENT TYPE Base").close();
    database.command("sql", "CREATE PROPERTY Base.k INTEGER").close();
    database.command("sql", "CREATE INDEX ON Base (k) NOTUNIQUE").close();
    database.command("sql", "CREATE DOCUMENT TYPE Sub").close();
    database.command("sql", "CREATE PROPERTY Sub.k INTEGER").close();
    database.command("sql", "CREATE INDEX subByK ON Sub (k) UNIQUE").close();
    database.command("sql", "ALTER TYPE Sub SUPERTYPE +Base").close();
    insert("Sub", 2);

    database.transaction(() -> {
      database.command("sql", "INSERT INTO Sub SET k = 3").close();
      database.command("sql", "REBUILD INDEX subByK").close();
    });

    assertThat(database.getSchema().existsIndex("subByK")).isTrue();
    assertThat(database.getSchema().existsIndex("Sub[k]")).isFalse();
    assertThat(ownIndex("Sub").getName()).isEqualTo("subByK");
    assertThat(ownIndex("Sub").isUnique()).isTrue();
    assertThat(ownIndex("Sub").countEntries()).isEqualTo(2);
  }

  /** CREATE INDEX itself keeps refusing an index of the type that an inherited index covers: only the replay of a dropped one is let through. */
  @Test
  void createIndexStillRefusesAnIndexAnInheritedIndexCovers() {
    database.command("sql", "CREATE DOCUMENT TYPE Base").close();
    database.command("sql", "CREATE PROPERTY Base.k INTEGER").close();
    database.command("sql", "CREATE INDEX ON Base (k) NOTUNIQUE").close();
    database.command("sql", "CREATE DOCUMENT TYPE Sub EXTENDS Base").close();

    assertThatThrownBy(() -> database.command("sql", "CREATE INDEX ON Sub (k) UNIQUE").close()).isInstanceOf(
        IllegalArgumentException.class);
    assertThat(ownIndex("Sub")).isNull();
  }

  /**
   * A replacement ({@code withReplaceIfIncompatible}) of the type's own index that the stored data refuses puts the old index back. That
   * restore went through the create path as well, found the index of the super type and was refused: the type lost its index.
   */
  @Test
  void aFailedReplacementPutsBackTheIndexOfTheType() {
    createHierarchy("NOTUNIQUE", "NOTUNIQUE");
    insert("Sub", 2);
    final List<String> before = indexes();

    final TypeIndexBuilder replacement = database.getSchema().buildTypeIndex("Sub", new String[] { "k" })
        .withType(Schema.INDEX_TYPE.LSM_TREE);
    replacement.withUnique(true);
    replacement.withReplaceIfIncompatible(true);
    assertThatThrownBy(replacement::create).isInstanceOf(IndexException.class).hasMessageContaining("Duplicated key");

    assertThat(indexes()).isEqualTo(before);
    assertThat(ownIndex("Sub").isUnique()).isFalse();
    assertThat(ownIndex("Sub").countEntries()).isEqualTo(3);
    assertThat(indexHolds("Sub", 2)).isTrue();
  }
}
