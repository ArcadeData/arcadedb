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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code TRUNCATE TYPE} drops the indexes of the type, deletes the records and builds the indexes again. An index of the type that an
 * index of its super type covers as well (the type had it before it was linked to the super type) is refused by the create path once it
 * is dropped, so the statement failed after every record was deleted and the index was gone for good. Such an index is left in place.
 * <p>
 * "Covers" is what the create path decides over, so it is the same lookup here: an index of the same family (a key index, FULL_TEXT or
 * COLUMNAR) on the same properties of a super type, whatever its kind (LSM_TREE or HASH) or uniqueness.
 */
class TruncateTypeKeepsIndexCoveredByInheritedIndexTest extends TestHelper {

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

  /** The index of every type of the hierarchy by name, kind and uniqueness: what a truncate must leave as it found it. */
  private List<String> indexes(final String... typeNames) {
    final List<String> names = new ArrayList<>();
    for (final String type : typeNames)
      for (final TypeIndex index : database.getSchema().getType(type).getAllIndexes(false))
        names.add(index.getName() + " " + index.getType() + (index.isUnique() ? " UNIQUE" : " NOTUNIQUE"));
    return names;
  }

  private List<String> indexes() {
    return indexes("Base", "Sub");
  }

  /** Ground truth: {@code count(@rid)} scans the records, where {@code countType()} and {@code count(*)} read bucket counters. */
  private long count(final String typeName) {
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM " + typeName)) {
      return rs.next().<Long>getProperty("c");
    }
  }

  private TypeIndex ownIndex(final String typeName) {
    return database.getSchema().getType(typeName).getIndexByProperties("k");
  }

  private boolean indexHolds(final String typeName, final int key) {
    return ownIndex(typeName).get(new Object[] { key }).hasNext();
  }

  private void insert(final String typeName, final int key) {
    database.transaction(() -> database.command("sql", "INSERT INTO " + typeName + " SET k = ?", key).close());
  }

  @Test
  void anIndexAnInheritedEquivalentIndexCoversSurvivesTheTruncate() {
    createHierarchy("UNIQUE", "NOTUNIQUE");
    final List<String> before = indexes();
    final TypeIndex subIndex = ownIndex("Sub");

    database.command("sql", "TRUNCATE TYPE Sub UNSAFE").close();

    assertThat(count("Sub")).isZero();
    assertThat(count("Base")).isEqualTo(1);
    assertThat(indexes()).isEqualTo(before);
    // left in place, not dropped and created again
    assertThat(ownIndex("Sub")).isSameAs(subIndex);

    reopenDatabase();
    assertThat(indexes()).isEqualTo(before);
  }

  @Test
  void anIndexWhoseDefinitionDiffersFromTheInheritedOneSurvivesTheTruncate() {
    createHierarchy("NOTUNIQUE", "UNIQUE");
    final List<String> before = indexes();

    database.command("sql", "TRUNCATE TYPE Sub UNSAFE").close();

    assertThat(count("Sub")).isZero();
    assertThat(count("Base")).isEqualTo(1);
    assertThat(indexes()).isEqualTo(before);
  }

  /**
   * The create path looks for the index of the same FAMILY on the properties, and every key index kind (LSM_TREE, HASH) is one family:
   * a HASH index of the type next to an inherited LSM_TREE one, or the other way round, is refused as the same kind is.
   */
  @ParameterizedTest(name = "Base {0}, Sub {1}")
  @CsvSource({ "UNIQUE,NOTUNIQUE", "NOTUNIQUE,UNIQUE", "UNIQUE,UNIQUE", "NOTUNIQUE,NOTUNIQUE", "UNIQUE,NOTUNIQUE_HASH",
      "UNIQUE,UNIQUE_HASH", "NOTUNIQUE,UNIQUE_HASH", "UNIQUE_HASH,NOTUNIQUE", "UNIQUE_HASH,UNIQUE", "NOTUNIQUE_HASH,UNIQUE_HASH" })
  void anIndexSurvivesTheTruncateWhateverItsKindAndUniquenessAreAndTheyAreMaintained(final String baseIndex, final String subIndex) {
    createHierarchy(baseIndex, subIndex);
    final List<String> before = indexes();

    database.command("sql", "TRUNCATE TYPE Sub UNSAFE").close();

    assertThat(count("Sub")).isZero();
    assertThat(count("Base")).isEqualTo(1);
    assertThat(indexes()).isEqualTo(before);

    // the deletes took the entries of Sub out of both indexes, and nothing else
    assertThat(ownIndex("Sub").countEntries()).isZero();
    assertThat(indexHolds("Sub", 2)).isFalse();
    assertThat(indexHolds("Sub", 3)).isFalse();
    assertThat(ownIndex("Base").countEntries()).isEqualTo(1);
    assertThat(indexHolds("Base", 1)).isTrue();
    assertThat(indexHolds("Base", 2)).isFalse();

    // the keys are free again, and the new records are in the own index of Sub and in the one of Base
    insert("Sub", 2);
    insert("Sub", 3);
    assertThat(count("Sub")).isEqualTo(2);
    assertThat(ownIndex("Sub").countEntries()).isEqualTo(2);
    assertThat(indexHolds("Sub", 2)).isTrue();
    assertThat(indexHolds("Sub", 3)).isTrue();
    assertThat(ownIndex("Base").countEntries()).isEqualTo(3);
  }

  @ParameterizedTest(name = "Sub {0}")
  @CsvSource({ "UNIQUE", "UNIQUE_HASH" })
  void theKeptIndexKeepsEnforcingItsConstraint(final String subIndex) {
    // Sub is the only one that carries the constraint, so it is the own index of Sub that decides below
    createHierarchy("NOTUNIQUE", subIndex);

    database.command("sql", "TRUNCATE TYPE Sub UNSAFE").close();

    // a key the truncate freed is accepted once...
    insert("Sub", 2);
    assertThat(indexHolds("Sub", 2)).isTrue();

    // ... and refused the second time by the UNIQUE index of Sub, which Base does not enforce
    assertThatThrownBy(() -> insert("Sub", 2)).isInstanceOf(DuplicatedKeyException.class);
    assertThat(count("Sub")).isEqualTo(1);
    assertThat(ownIndex("Sub").countEntries()).isEqualTo(1);
  }

  /**
   * More records than a batch: the kept index is maintained by the deletes of several committed batches, which the drop and rebuild
   * exists to avoid for the indexes it takes (#4352). It has to be empty, and usable, all the same.
   */
  @Test
  void theKeptIndexIsEmptyAndUsableAfterATruncateOfSeveralBatches() {
    database.getConfiguration().setValue(GlobalConfiguration.TRUNCATE_BATCH_SIZE, 10);
    createHierarchy("NOTUNIQUE", "UNIQUE");

    final int total = 200;
    database.transaction(() -> {
      for (int i = 0; i < total; i++)
        database.command("sql", "INSERT INTO Sub SET k = ?", 1_000 + i).close();
    });
    assertThat(ownIndex("Sub").countEntries()).isEqualTo(total + 2);

    database.command("sql", "TRUNCATE TYPE Sub UNSAFE").close();

    assertThat(count("Sub")).isZero();
    assertThat(ownIndex("Sub").countEntries()).isZero();
    assertThat(ownIndex("Base").countEntries()).isEqualTo(1);

    // every key again, in the batches the truncate deleted them in
    database.transaction(() -> {
      for (int i = 0; i < total; i++)
        database.command("sql", "INSERT INTO Sub SET k = ?", 1_000 + i).close();
    });
    assertThat(count("Sub")).isEqualTo(total);
    assertThat(ownIndex("Sub").countEntries()).isEqualTo(total);
    assertThatThrownBy(() -> insert("Sub", 1_000)).isInstanceOf(DuplicatedKeyException.class);
  }

  /**
   * TRUNCATE POLYMORPHIC of the super type: the index of the super type is dropped and built again, and the one of the sub type, which
   * the rebuilt one covers, would be refused after every record was deleted.
   */
  @Test
  void aPolymorphicTruncateKeepsTheIndexOfASubTypeTheIndexOfItsSuperTypeCovers() {
    createHierarchy("UNIQUE", "NOTUNIQUE");
    final List<String> before = indexes();

    database.command("sql", "TRUNCATE TYPE Base POLYMORPHIC UNSAFE").close();

    assertThat(count("Base")).isZero();
    assertThat(count("Sub")).isZero();
    assertThat(indexes()).isEqualTo(before);
    assertThat(ownIndex("Base").countEntries()).isZero();
    assertThat(ownIndex("Sub").countEntries()).isZero();

    insert("Base", 1);
    insert("Sub", 2);
    assertThat(count("Base")).isEqualTo(2);
    assertThat(ownIndex("Base").countEntries()).isEqualTo(2);
    assertThat(ownIndex("Sub").countEntries()).isEqualTo(1);
    assertThat(indexHolds("Base", 1)).isTrue();
    assertThat(indexHolds("Base", 2)).isTrue();
    assertThat(indexHolds("Sub", 2)).isTrue();
    // the UNIQUE index of Base spans the buckets of Sub
    assertThatThrownBy(() -> insert("Sub", 1)).isInstanceOf(DuplicatedKeyException.class);

    reopenDatabase();
    assertThat(indexes()).isEqualTo(before);
  }

  /** Every type of a three-level chain declares an index that the ones above cover. */
  @Test
  void aTypeBelowTwoSuperTypesThatCoverItsIndexKeepsIt() {
    database.command("sql", "CREATE DOCUMENT TYPE Root").close();
    database.command("sql", "CREATE PROPERTY Root.k INTEGER").close();
    database.command("sql", "CREATE INDEX ON Root (k) UNIQUE").close();
    database.command("sql", "CREATE DOCUMENT TYPE Mid").close();
    database.command("sql", "CREATE PROPERTY Mid.k INTEGER").close();
    database.command("sql", "CREATE INDEX ON Mid (k) NOTUNIQUE").close();
    database.command("sql", "ALTER TYPE Mid SUPERTYPE +Root").close();
    database.command("sql", "CREATE DOCUMENT TYPE Leaf").close();
    database.command("sql", "CREATE PROPERTY Leaf.k INTEGER").close();
    database.command("sql", "CREATE INDEX ON Leaf (k) NOTUNIQUE").close();
    database.command("sql", "ALTER TYPE Leaf SUPERTYPE +Mid").close();
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Root SET k = 1").close();
      database.command("sql", "INSERT INTO Mid SET k = 2").close();
      database.command("sql", "INSERT INTO Leaf SET k = 3").close();
    });
    final List<String> before = indexes("Root", "Mid", "Leaf");

    database.command("sql", "TRUNCATE TYPE Leaf UNSAFE").close();

    assertThat(count("Leaf")).isZero();
    assertThat(count("Root")).isEqualTo(2);
    assertThat(indexes("Root", "Mid", "Leaf")).isEqualTo(before);

    // the middle type: the one of the root covers its index, and the one of the leaf is covered by both
    database.command("sql", "TRUNCATE TYPE Mid POLYMORPHIC UNSAFE").close();

    assertThat(count("Mid")).isZero();
    assertThat(count("Root")).isEqualTo(1);
    assertThat(indexes("Root", "Mid", "Leaf")).isEqualTo(before);

    // and the whole chain
    database.command("sql", "TRUNCATE TYPE Root POLYMORPHIC UNSAFE").close();

    assertThat(count("Root")).isZero();
    assertThat(indexes("Root", "Mid", "Leaf")).isEqualTo(before);
    insert("Leaf", 3);
    assertThat(indexHolds("Leaf", 3)).isTrue();
    assertThat(indexHolds("Root", 3)).isTrue();
  }

  /**
   * An index the create path takes is still dropped and built again: the filter must not be wider than the refusal. A FULL_TEXT index
   * is not of the family of the key index of the super type on the same property, the two coexist.
   */
  @Test
  void anIndexOfAnotherFamilyThanTheInheritedOneIsStillDroppedAndBuiltAgain() {
    database.command("sql", "CREATE DOCUMENT TYPE Base").close();
    database.command("sql", "CREATE PROPERTY Base.txt STRING").close();
    database.command("sql", "CREATE INDEX ON Base (txt) NOTUNIQUE").close();
    database.command("sql", "CREATE DOCUMENT TYPE Sub").close();
    database.command("sql", "CREATE PROPERTY Sub.txt STRING").close();
    database.command("sql", "CREATE INDEX ON Sub (txt) FULL_TEXT").close();
    database.command("sql", "ALTER TYPE Sub SUPERTYPE +Base").close();
    database.transaction(() -> database.command("sql", "INSERT INTO Sub SET txt = 'hello world'").close());
    final TypeIndex fullText = database.getSchema().getType("Sub").getIndexByProperties("txt");
    assertThat(fullText.getType()).isEqualTo(Schema.INDEX_TYPE.FULL_TEXT);

    database.command("sql", "TRUNCATE TYPE Sub UNSAFE").close();

    assertThat(count("Sub")).isZero();
    final TypeIndex rebuilt = database.getSchema().getType("Sub").getIndexByProperties("txt");
    assertThat(rebuilt.getType()).isEqualTo(Schema.INDEX_TYPE.FULL_TEXT);
    assertThat(rebuilt).isNotSameAs(fullText);
    assertThat(rebuilt.countEntries()).isZero();
  }

  @Test
  void aTruncateOfATypeWhoseIndexesNothingCoversStillDropsAndRebuildsThem() {
    database.command("sql", "CREATE DOCUMENT TYPE Plain").close();
    database.command("sql", "CREATE PROPERTY Plain.k INTEGER").close();
    database.command("sql", "CREATE INDEX ON Plain (k) UNIQUE").close();
    database.transaction(() -> database.command("sql", "INSERT INTO Plain SET k = 1").close());
    final TypeIndex before = database.getSchema().getType("Plain").getIndexByProperties("k");

    database.command("sql", "TRUNCATE TYPE Plain UNSAFE").close();

    assertThat(count("Plain")).isZero();
    assertThat(database.getSchema().getType("Plain").getAllIndexes(false)).hasSize(1);
    final TypeIndex after = database.getSchema().getType("Plain").getIndexByProperties("k");
    assertThat(after.isUnique()).isTrue();
    assertThat(after.countEntries()).isZero();
    assertThat(after).isNotSameAs(before);
  }
}
