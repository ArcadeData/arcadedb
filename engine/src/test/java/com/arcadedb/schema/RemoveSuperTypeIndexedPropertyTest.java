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
import com.arcadedb.database.bucketselectionstrategy.BucketSelectionStrategy;
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression for #12038: {@code ALTER TYPE C SUPERTYPE -P} removed the declaration of a property an index of C (or of a type
 * below C) stands on, which {@code DROP PROPERTY P.k} refuses, and left the index keyed on a property C no longer declares.
 * The removal is refused, naming the index, and nothing changes; a property C still has (declared by C itself or inherited
 * through another super type, as the same type) does not count.
 */
class RemoveSuperTypeIndexedPropertyTest extends TestHelper {

  @Test
  void indexOfTheTypeOnAPropertyOnlyTheSuperTypeDeclaresRefusesTheRemoval() {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE INDEX ON C (k) UNIQUE");
    database.transaction(() -> database.command("sql", "INSERT INTO C SET k = 1"));

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE C SUPERTYPE -P"))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("'k'")//
        .hasMessageContaining("'C[k]'");

    assertUnchanged("C", "P", "C[k]");
    reopenDatabase();
    assertUnchanged("C", "P", "C[k]");

    // the property still converts the value the index keys: the string '1' is the integer 1 already held
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO C SET k = '1'")))//
        .isInstanceOf(DuplicatedKeyException.class);
  }

  @Test
  void propertyDeclaredAboveTheSuperTypeRefusesTheRemoval() {
    database.command("sql", "CREATE DOCUMENT TYPE G");
    database.command("sql", "CREATE PROPERTY G.k INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE P EXTENDS G");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");
    database.command("sql", "CREATE INDEX ON C (k) NOTUNIQUE");

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE C SUPERTYPE -P"))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("'C[k]'");

    assertUnchanged("C", "P", "C[k]");
  }

  @Test
  void indexOfATypeBelowRefusesTheRemoval() {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");
    database.command("sql", "CREATE DOCUMENT TYPE X EXTENDS C");
    database.command("sql", "CREATE DOCUMENT TYPE Y EXTENDS X");
    database.command("sql", "CREATE INDEX ON Y (k) NOTUNIQUE");

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE C SUPERTYPE -P"))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("'Y[k]'");

    assertUnchanged("C", "P", "Y[k]");
    assertThat(database.getSchema().getType("Y").getPolymorphicPropertyNames()).contains("k");
  }

  @Test
  void compositeIndexRefusesTheRemoval() {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");
    database.command("sql", "CREATE PROPERTY C.s STRING");
    database.command("sql", "CREATE INDEX ON C (s, k) UNIQUE");

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE C SUPERTYPE -P"))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("'k'")//
        .hasMessageContaining("'C[s,k]'");

    assertUnchanged("C", "P", "C[s,k]");
  }

  @Test
  void byItemIndexRefusesTheRemoval() {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.tags LIST OF STRING");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");
    database.command("sql", "CREATE INDEX ON C (tags BY ITEM) NOTUNIQUE");

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE C SUPERTYPE -P"))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("'tags'");

    assertThat(database.getSchema().getType("C").isSubTypeOf("P")).isTrue();
  }

  @Test
  void propertyTheTypeDeclaresItselfAllowsTheRemoval() {
    // a type declares a property a super type also declares only when the link comes after both (it is warned about, not refused)
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE C");
    database.command("sql", "CREATE PROPERTY C.k INTEGER");
    database.command("sql", "CREATE INDEX ON C (k) UNIQUE");
    database.command("sql", "ALTER TYPE C SUPERTYPE +P");

    database.command("sql", "ALTER TYPE C SUPERTYPE -P");

    assertThat(database.getSchema().getType("C").isSubTypeOf("P")).isFalse();
    assertThat(database.getSchema().existsIndex("C[k]")).isTrue();
  }

  @Test
  void propertyInheritedThroughAnotherSuperTypeAllowsTheRemoval() {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE Q");
    database.command("sql", "CREATE PROPERTY Q.k INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P, Q");
    database.command("sql", "CREATE INDEX ON C (k) UNIQUE");

    database.command("sql", "ALTER TYPE C SUPERTYPE -P");

    assertThat(database.getSchema().getType("C").isSubTypeOf("P")).isFalse();
    assertThat(database.getSchema().getType("C").isSubTypeOf("Q")).isTrue();
    assertThat(database.getSchema().existsIndex("C[k]")).isTrue();
  }

  @Test
  void propertyInheritedThroughAnotherSuperTypeAsAnotherTypeRefusesTheRemoval() throws Exception {
    // C resolves k through P first, so C[k] is keyed INTEGER: without P, k would be the STRING of Q and the index stale. Since #12732
    // the two declarations cannot disagree from the start, so the file of a database written before is edited to make them
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE Q");
    database.command("sql", "CREATE PROPERTY Q.k INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P, Q");
    database.command("sql", "CREATE INDEX ON C (k) UNIQUE");
    reopenWithPropertyAttribute("Q", "k", "type", "STRING");

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE C SUPERTYPE -P"))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("'k'")//
        .hasMessageContaining("STRING")//
        .hasMessageContaining("INTEGER")//
        .hasMessageContaining("'C[k]'");

    assertUnchanged("C", "P", "C[k]");
    assertThat(database.getSchema().getType("C").getPolymorphicProperty("k").getType()).isEqualTo(Type.INTEGER);
  }

  @Test
  void itemTypeOfAListInheritedFromAnotherSuperTypeRefusesTheRemoval() throws Exception {
    // a database written before #12732, as above
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.tags LIST OF STRING");
    database.command("sql", "CREATE DOCUMENT TYPE Q");
    database.command("sql", "CREATE PROPERTY Q.tags LIST OF STRING");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P, Q");
    database.command("sql", "CREATE INDEX ON C (tags BY ITEM) NOTUNIQUE");
    reopenWithPropertyAttribute("Q", "tags", "of", "INTEGER");

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE C SUPERTYPE -P"))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("LIST OF INTEGER instead of LIST OF STRING");

    assertThat(database.getSchema().getType("C").isSubTypeOf("P")).isTrue();
  }

  @Test
  void subTypeStillReachingThePropertyAnotherWayAllowsTheRemoval() {
    // D reaches P both through C and directly: cutting C from P leaves D its k, and D[k] keyed on it
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");
    database.command("sql", "CREATE DOCUMENT TYPE D EXTENDS C, P");
    database.command("sql", "CREATE INDEX ON D (k) UNIQUE");

    database.command("sql", "ALTER TYPE C SUPERTYPE -P");

    assertThat(database.getSchema().getType("C").isSubTypeOf("P")).isFalse();
    assertThat(database.getSchema().getType("D").isSubTypeOf("P")).isTrue();
    assertThat(database.getSchema().getType("D").getPolymorphicPropertyNames()).contains("k");
    assertThat(database.getSchema().existsIndex("D[k]")).isTrue();
  }

  @Test
  void vertexTypeRefusesTheRemoval() {
    database.command("sql", "CREATE VERTEX TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE VERTEX TYPE C EXTENDS P");
    database.command("sql", "CREATE INDEX ON C (k) NOTUNIQUE");

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE C SUPERTYPE -P"))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("'C[k]'");

    assertUnchanged("C", "P", "C[k]");
  }

  @Test
  void setSuperTypesRefusesTheRemovalToo() {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");
    database.command("sql", "CREATE INDEX ON C (k) UNIQUE");

    final DocumentType type = database.getSchema().getType("C");
    assertThatThrownBy(() -> type.setSuperTypes(Collections.emptyList()))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("'C[k]'");

    assertUnchanged("C", "P", "C[k]");
  }

  @Test
  void replacementAddedBeforeTheRemovalAllowsTheSwap() {
    // each removal is judged where it is applied, in the order written: +Q first leaves C its k when P goes
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE Q");
    database.command("sql", "CREATE PROPERTY Q.k INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");
    database.command("sql", "CREATE INDEX ON C (k) UNIQUE");
    database.transaction(() -> database.command("sql", "INSERT INTO C SET k = 1"));

    database.command("sql", "ALTER TYPE C SUPERTYPE +Q, -P");

    assertThat(superTypeNames("C")).containsExactly("Q");
    assertThat(database.getSchema().existsIndex("C[k]")).isTrue();
    assertThat(database.query("sql", "SELECT FROM C WHERE k = 1").stream().count()).isEqualTo(1L);
  }

  @Test
  void replacementWrittenAfterTheRemovalIsRefusedAtTheRemovalAndTheMessageSaysHowToSwap() {
    // -P, +Q is judged at -P, when C has no other provider of k yet: the refusal names the way out (add the replacement first), and
    // the statement stops there, before the addition. The same holds for setSuperTypes, which removes before it adds
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE Q");
    database.command("sql", "CREATE PROPERTY Q.k INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");
    database.command("sql", "CREATE INDEX ON C (k) UNIQUE");

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE C SUPERTYPE -P, +Q"))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("'C[k]'")//
        .hasMessageContaining("add a super type that provides it before removing 'P'");

    final DocumentType type = database.getSchema().getType("C");
    assertThatThrownBy(() -> type.setSuperTypes(List.of(database.getSchema().getType("Q"))))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("'C[k]'");

    assertUnchanged("C", "P", "C[k]");
    assertThat(superTypeNames("C")).containsExactly("P");
  }

  @Test
  void replacementThatDoesNotProvideThePropertyIsRefusedAndChangesNothing() {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE Q");
    database.command("sql", "CREATE PROPERTY Q.other STRING");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");
    database.command("sql", "CREATE INDEX ON C (k) UNIQUE");

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE C SUPERTYPE +Q, -P"))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("'k'")//
        .hasMessageContaining("'C[k]'");

    // the removal is what was refused, and the addition in front of it is taken back with it (issue #15441): C still has its k
    assertUnchanged("C", "P", "C[k]");
    assertThat(superTypeNames("C")).containsExactly("P");
  }

  @Test
  void removingTwoSuperTypesOfWhichOneStillProvidesThePropertyStopsAtTheSecond() {
    // each removal is judged against the real state: the first one leaves C its k (Q has it), the second would not, and the
    // statement that is refused takes the first one back (issue #15441)
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE Q");
    database.command("sql", "CREATE PROPERTY Q.k INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P, Q");
    database.command("sql", "CREATE INDEX ON C (k) UNIQUE");

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE C SUPERTYPE -P, -Q"))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("'C[k]'")//
        .hasMessageContaining("removing 'Q'");

    // the index never stood on a property its type lost: C keeps k, and both links, in the order it had them
    assertUnchanged("C", "Q", "C[k]");
    assertUnchanged("C", "P", "C[k]");
    assertThat(superTypeNames("C")).containsExactly("P", "Q");
  }

  @Test
  void refusedRemovalNeverTouchesTheLinkSoNoReaderCanSeeTheTypeOutOfItsSuperType() {
    // decided before the link is touched: the polymorphic buckets a lock-free SELECT FROM P reads are the very list it read before,
    // not one recomputed without the buckets of C and then once more with them for a statement that changes nothing. Every
    // recomputation publishes a new unmodifiable list (the copy-on-write contract of issue #6678), so the instance is what tells
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");
    database.command("sql", "CREATE INDEX ON C (k) UNIQUE");

    final DocumentType p = database.getSchema().getType("P");
    final List<Bucket> polymorphicBuckets = p.getBuckets(true);
    assertThat(polymorphicBuckets).hasSizeGreaterThan(p.getBuckets(false).size());

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE C SUPERTYPE -P")).isInstanceOf(SchemaException.class);

    assertThat(p.getBuckets(true)).isSameAs(polymorphicBuckets);
  }

  @Test
  void removeSuperTypeByNameRefusesTheRemoval() {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");
    database.command("sql", "CREATE INDEX ON C (k) UNIQUE");

    final DocumentType type = database.getSchema().getType("C");
    assertThatThrownBy(() -> type.removeSuperType("P"))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("'C[k]'");

    assertUnchanged("C", "P", "C[k]");
  }

  @Test
  void refusalInsideATransactionLeavesTheTypeAndItsRecordsAlone() {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");
    database.command("sql", "CREATE INDEX ON C (k) UNIQUE");

    final DocumentType type = database.getSchema().getType("C");
    assertThatThrownBy(() -> database.transaction(() -> {
      database.command("sql", "INSERT INTO C SET k = 1");
      type.removeSuperType("P");
    })).isInstanceOf(SchemaException.class);

    assertUnchanged("C", "P", "C[k]");
    database.transaction(() -> database.command("sql", "INSERT INTO C SET k = '2'"));
    assertThat(database.query("sql", "SELECT FROM C WHERE k = 2").stream().count()).isEqualTo(1L);
  }

  @Test
  void dropTypeIsNotRefusedForAnIndexOnAPropertyItInherits() {
    // DROP TYPE detaches the type from its super types and drops its indexes itself: the refusal does not apply to it
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE D EXTENDS P");
    database.command("sql", "CREATE INDEX ON D (k) UNIQUE");
    database.command("sql", "CREATE DOCUMENT TYPE E EXTENDS D");

    database.command("sql", "DROP TYPE D");

    assertThat(database.getSchema().existsType("D")).isFalse();
    assertThat(database.getSchema().existsIndex("D[k]")).isFalse();
    assertThat(database.getSchema().getType("E").isSubTypeOf("P")).isTrue();
  }

  @Test
  void indexOfTheSuperTypeOnlyAllowsTheRemoval() {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE INDEX ON P (k) UNIQUE");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");

    database.command("sql", "ALTER TYPE C SUPERTYPE -P");

    assertThat(database.getSchema().getType("C").isSubTypeOf("P")).isFalse();
    assertThat(database.getSchema().existsIndex("P[k]")).isTrue();
  }

  @Test
  void setSuperTypesRefusedForTheNewSuperTypeKeepsTheOldOnes() {
    // issue #15980: the removals run before the additions, so a new super type refused for a property declared
    // with another kind left the type without the super types it had
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE DOCUMENT TYPE R");
    database.command("sql", "CREATE DOCUMENT TYPE Q");
    database.command("sql", "CREATE PROPERTY Q.code INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P, R");
    database.command("sql", "CREATE PROPERTY C.code STRING");

    final DocumentType type = database.getSchema().getType("C");
    assertThatThrownBy(() -> type.setSuperTypes(List.of(database.getSchema().getType("Q"))))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("'code'");

    assertThat(superTypeNames("C")).containsExactly("P", "R");
    assertThat(database.getSchema().getType("P").getSubTypes()).extracting(DocumentType::getName).contains("C");
    assertThat(database.getSchema().getType("R").getSubTypes()).extracting(DocumentType::getName).contains("C");
    reopenDatabase();
    assertThat(superTypeNames("C")).containsExactly("P", "R");
  }

  @Test
  void setSuperTypesRefusedPutsTheRemovedSuperTypeBackInItsPlace() {
    // R is kept and P is linked again behind it: the order, which decides the declaration of `k` the type inherits, is saved too
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER (default 1)");
    database.command("sql", "CREATE DOCUMENT TYPE R");
    database.command("sql", "CREATE PROPERTY R.k INTEGER (default 2)");
    database.command("sql", "CREATE DOCUMENT TYPE Q");
    database.command("sql", "CREATE PROPERTY Q.code INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P, R");
    database.command("sql", "CREATE PROPERTY C.code STRING");
    database.command("sql", "CREATE DOCUMENT TYPE D EXTENDS P");

    final Schema schema = database.getSchema();
    assertThatThrownBy(() -> schema.getType("C").setSuperTypes(List.of(schema.getType("R"), schema.getType("Q"))))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("'code'");

    for (int i = 0; i < 2; i++) {
      assertThat(superTypeNames("C")).containsExactly("P", "R");
      assertThat(database.getSchema().getType("C").getPolymorphicProperty("k").getDefaultValue()).isEqualTo(1);
      if (i == 0) {
        assertThat(schema.getType("P").getSubTypes()).extracting(DocumentType::getName).containsExactly("C", "D");
        reopenDatabase();
      }
    }
  }

  @Test
  void setSuperTypesRefusedPutsTheIndexesOfTheRemovedSuperTypeBack() {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.k INTEGER");
    database.command("sql", "CREATE INDEX ON P (k) UNIQUE");
    database.command("sql", "CREATE DOCUMENT TYPE Q");
    database.command("sql", "CREATE PROPERTY Q.code INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");
    database.command("sql", "CREATE PROPERTY C.code STRING");
    database.transaction(() -> database.command("sql", "INSERT INTO C SET k = 1"));

    final Schema schema = database.getSchema();
    assertThatThrownBy(() -> schema.getType("C").setSuperTypes(List.of(schema.getType("Q")))).isInstanceOf(SchemaException.class);

    for (int i = 0; i < 2; i++) {
      assertThat(superTypeNames("C")).containsExactly("P");
      assertThat(((TypeIndex) database.getSchema().getIndexByName("P[k]")).get(new Object[] { 1 }).hasNext()).isTrue();
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO P SET k = 1")))//
          .isInstanceOf(DuplicatedKeyException.class);
      if (i == 0)
        reopenDatabase();
    }
  }

  @Test
  void setSuperTypesRefusedTakesBackTheSuperTypeAlreadyAddedAndItsStrategy() {
    // Q1, whose bucket selection strategy C would inherit, is accepted before Q2 is refused
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE DOCUMENT TYPE Q1");
    database.command("sql", "ALTER TYPE Q1 BucketSelectionStrategy `thread`");
    database.command("sql", "CREATE DOCUMENT TYPE Q2");
    database.command("sql", "CREATE PROPERTY Q2.code INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");
    database.command("sql", "CREATE PROPERTY C.code STRING");
    database.command("sql", "CREATE PROPERTY C.id STRING");
    database.command("sql", "CREATE INDEX ON C (id) UNIQUE");
    database.command("sql", "ALTER TYPE C BucketSelectionStrategy `partitioned('id')`");
    database.transaction(() -> database.command("sql", "INSERT INTO C SET id = 'a'"));

    final Schema schema = database.getSchema();
    assertThatThrownBy(() -> schema.getType("C").setSuperTypes(List.of(schema.getType("Q1"), schema.getType("Q2"))))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("'Q2'");

    for (int i = 0; i < 2; i++) {
      final DocumentType c = database.getSchema().getType("C");
      assertThat(superTypeNames("C")).containsExactly("P");
      assertThat(database.getSchema().getType("Q1").getSubTypes()).isEmpty();
      assertThat(c.getBucketSelectionStrategy().getName()).isEqualTo("partitioned");
      assertThat(c.isNeedsRepartition()).isFalse();
      assertThat(database.query("sql", "SELECT FROM C WHERE id = 'a'").stream().count()).isEqualTo(1L);
      if (i == 0)
        reopenDatabase();
    }
  }

  @Test
  void setSuperTypesRefusedRelinksASuperTypeWhoseStrategyTheTypeCannotTake() {
    // P was partitioned after C was linked, and lost its partition index since: a new link to it would copy that strategy to C, which
    // refuses it. The link held, so it is put back as it was
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.id STRING");
    database.command("sql", "CREATE INDEX ON P (id) UNIQUE");
    database.command("sql", "CREATE DOCUMENT TYPE Q");
    database.command("sql", "CREATE PROPERTY Q.code INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");
    database.command("sql", "CREATE PROPERTY C.code STRING");
    database.command("sql", "ALTER TYPE P BucketSelectionStrategy `partitioned('id')`");
    database.command("sql", "DROP INDEX `P[id]`");

    final Schema schema = database.getSchema();
    assertThatThrownBy(() -> schema.getType("C").setSuperTypes(List.of(schema.getType("Q"))))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("'Q'")//
        .hasNoSuppressedExceptions();

    assertThat(superTypeNames("C")).containsExactly("P");
    assertThat(schema.getType("C").getBucketSelectionStrategy().getName()).isEqualTo("round-robin");
  }

  @Test
  void setSuperTypesRefusedKeepsAStrategyTheTypeCouldNotBeGivenAgain() {
    // C lost its partition index after it was partitioned: assigning the strategy again is refused, so it must never be replaced
    database.command("sql", "CREATE DOCUMENT TYPE Q1");
    database.command("sql", "CREATE DOCUMENT TYPE Q2");
    database.command("sql", "CREATE PROPERTY Q2.code INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE C");
    database.command("sql", "CREATE PROPERTY C.code STRING");
    database.command("sql", "CREATE INDEX ON C (code) UNIQUE");
    database.command("sql", "ALTER TYPE C BucketSelectionStrategy `partitioned('code')`");
    database.command("sql", "DROP INDEX `C[code]`");

    final Schema schema = database.getSchema();
    final DocumentType c = schema.getType("C");
    final BucketSelectionStrategy strategy = c.getBucketSelectionStrategy();
    assertThatThrownBy(() -> c.setSuperTypes(List.of(schema.getType("Q1"), schema.getType("Q2"))))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("'Q2'")//
        .hasNoSuppressedExceptions();

    assertThat(superTypeNames("C")).isEmpty();
    assertThat(c.getBucketSelectionStrategy()).isSameAs(strategy);
  }

  @Test
  void setSuperTypesInheritsTheStrategyAndARefusedStrategyTakesTheLinksBack() {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "ALTER TYPE T BucketSelectionStrategy `thread`");
    database.command("sql", "CREATE DOCUMENT TYPE Q");
    database.command("sql", "CREATE PROPERTY Q.id STRING");
    database.command("sql", "CREATE INDEX ON Q (id) UNIQUE");
    database.command("sql", "ALTER TYPE Q BucketSelectionStrategy `partitioned('id')`");
    database.command("sql", "DROP INDEX `Q[id]`");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");

    final Schema schema = database.getSchema();
    final DocumentType c = schema.getType("C");
    assertThatThrownBy(() -> c.setSuperTypes(List.of(schema.getType("Q"))))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("partitioned")//
        .hasNoSuppressedExceptions();
    assertThat(superTypeNames("C")).containsExactly("P");
    assertThat(schema.getType("Q").getSubTypes()).isEmpty();
    assertThat(c.getBucketSelectionStrategy().getName()).isEqualTo("round-robin");

    c.setSuperTypes(List.of(schema.getType("T")));
    reopenDatabase();
    assertThat(superTypeNames("C")).containsExactly("T");
    assertThat(database.getSchema().getType("C").getBucketSelectionStrategy().getName()).isEqualTo("thread");
  }

  @Test
  void setSuperTypesRefusedRelinksASuperTypeOfALegacyTimeSeriesHierarchy() {
    // a link a database written before #7581 can hold, wired as the schema load does: no new link is accepted above a TIMESERIES type
    database.command("sql", "CREATE TIMESERIES TYPE Reading TIMESTAMP ts TAGS (s STRING) FIELDS (v DOUBLE)");
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE DOCUMENT TYPE Q");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");
    final Schema schema = database.getSchema();
    final LocalDocumentType reading = (LocalDocumentType) schema.getType("Reading");
    final LocalDocumentType c = (LocalDocumentType) schema.getType("C");
    reading.superTypes.add(c);
    c.subTypes.add(reading);

    assertThatThrownBy(() -> c.setSuperTypes(List.of(schema.getType("Q"))))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("TIMESERIES")//
        .hasNoSuppressedExceptions();

    assertThat(superTypeNames("C")).containsExactly("P");
    assertThat(schema.getType("P").getSubTypes()).extracting(DocumentType::getName).containsExactly("C");
  }

  @Test
  void setSuperTypesRefusedRelinksASuperTypeThatDeclaresAPropertyWithAnotherKind() throws Exception {
    // a link a database written before #12732 can hold: P and C declare `code` with two kinds
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.code STRING");
    database.command("sql", "CREATE DOCUMENT TYPE Q");
    database.command("sql", "CREATE PROPERTY Q.code INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE C");
    database.command("sql", "CREATE PROPERTY C.code STRING");
    database.command("sql", "ALTER TYPE C SUPERTYPE +P");
    reopenWithPropertyAttribute("P", "code", "type", "INTEGER");

    final Schema schema = database.getSchema();
    assertThatThrownBy(() -> schema.getType("C").setSuperTypes(List.of(schema.getType("Q"))))//
        .isInstanceOf(SchemaException.class)//
        .hasMessageContaining("'Q'")//
        .hasNoSuppressedExceptions();

    reopenDatabase();
    assertThat(superTypeNames("C")).containsExactly("P");
  }

  private List<String> superTypeNames(final String type) {
    return database.getSchema().getType(type).getSuperTypes().stream().map(DocumentType::getName).toList();
  }

  private void assertUnchanged(final String type, final String superType, final String indexName) {
    assertThat(database.getSchema().getType(type).isSubTypeOf(superType)).isTrue();
    assertThat(database.getSchema().getType(superType).getSubTypes()).extracting(DocumentType::getName).contains(type);
    assertThat(database.getSchema().getType(type).getPolymorphicPropertyNames()).contains("k");
    final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName(indexName);
    assertThat(index.isValid()).isTrue();
  }

  /** Closes the database, sets one attribute of a property in the schema file (and its fallback copy), and opens it again. */
  private void reopenWithPropertyAttribute(final String type, final String property, final String attribute, final String value)
      throws Exception {
    database.close();
    final File schemaFile = new File(getDatabasePath() + File.separator + LocalSchema.SCHEMA_FILE_NAME);
    final JSONObject root = new JSONObject(Files.readString(schemaFile.toPath()));
    root.getJSONObject("types").getJSONObject(type).getJSONObject("properties").getJSONObject(property).put(attribute, value);
    Files.writeString(schemaFile.toPath(), root.toString());
    final File prev = new File(getDatabasePath() + File.separator + "schema.prev.json");
    if (prev.exists())
      Files.writeString(prev.toPath(), root.toString());
    database = factory.open();
  }
}
