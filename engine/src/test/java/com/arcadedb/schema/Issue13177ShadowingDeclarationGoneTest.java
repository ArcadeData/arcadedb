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
import com.arcadedb.exception.ValidationException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression for issue #13177: a type's own declaration of a property shadows the declaration of the same name of a super type that a
 * walk up meets only past it (#14766), so its records are not held to the super type's MIN, MAX, REGEXP, MANDATORY or NOTNULL. Taking
 * the shadowing declaration away ({@code DROP PROPERTY} of it, {@code DROP TYPE} of the intermediate type that holds it,
 * {@code ALTER PROPERTY ... NAME} of it) was accepted over records that violate the declaration they then start meeting, and every
 * later write to such a record failed, including updates that do not touch the property. Each of them is refused now, naming the
 * first violating record and changing nothing, as {@code CREATE PROPERTY} and {@code ALTER PROPERTY} are over stored records (#8943,
 * #9112) and {@code ALTER TYPE ... SUPERTYPE +} is (#12030). {@code ALTER TYPE ... SUPERTYPE -} only removes paths up the hierarchy,
 * so it never hands a record a declaration it was not held to.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13177ShadowingDeclarationGoneTest extends TestHelper {

  /** T.p has no constraint, S.p has the one under test, and T extends S: T.p shadows S.p. */
  private void shadowingPair(final String propertyType, final String constraint) {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE PROPERTY T.p " + propertyType);
    database.command("sql", "CREATE DOCUMENT TYPE S");
    database.command("sql", "CREATE PROPERTY S.p " + propertyType + " (" + constraint + ")");
    database.command("sql", "ALTER TYPE T SUPERTYPE +S");
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource(delimiter = '|', value = {
      "MANDATORY true  | INTEGER | INSERT INTO T SET other = 1 | MANDATORY",
      "NOTNULL true    | INTEGER | INSERT INTO T SET p = null  | NOT_NULL",
      "MIN 10          | INTEGER | INSERT INTO T SET p = 5     | MIN",
      "MAX 10          | INTEGER | INSERT INTO T SET p = 50    | MAX",
      "REGEXP '[a-z]+' | STRING  | INSERT INTO T SET p = 'ABC' | REGEXP" })
  void dropPropertyOfAShadowingPropertyIsRefusedOverViolatingRecords(final String constraint, final String propertyType,
      final String insert, final ValidationException.Kind kind) {
    shadowingPair(propertyType, constraint);
    final List<String> rids = new ArrayList<>();
    database.transaction(() -> {
      for (int i = 0; i < 2; i++)
        rids.add(insert(insert));
    });

    assertThatThrownBy(() -> database.command("sql", "DROP PROPERTY T.p"))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Cannot drop the property 'T.p': record ")
        .hasMessageContaining("of 'S'")
        // the first violating record is named: which of the two the scan meets first is the order of the buckets
        .satisfies(e -> assertThat(e.getMessage()).containsAnyOf(rids.toArray(new String[0])))
        .satisfies(e -> assertThat(((ValidationException) e).getKind()).isEqualTo(kind));

    // nothing changed: the property is still there and the records can still be written
    assertThat(database.getSchema().getType("T").existsProperty("p")).isTrue();
    assertThatCode(() -> database.transaction(() -> database.command("sql", "UPDATE T SET other = 2"))).doesNotThrowAnyException();
  }

  @Test
  void dropPropertyIsAcceptedOverConformingRecordsAndTheSuperTypeGovernsAfterwards() {
    shadowingPair("INTEGER", "MIN 10");
    database.transaction(() -> insert("INSERT INTO T SET p = 15"));

    assertThatCode(() -> database.command("sql", "DROP PROPERTY T.p")).doesNotThrowAnyException();

    assertThat(database.getSchema().getType("T").existsProperty("p")).isFalse();
    assertThatCode(() -> database.transaction(() -> database.command("sql", "UPDATE T SET other = 2"))).doesNotThrowAnyException();
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO T SET p = 5")))
        .isInstanceOf(ValidationException.class);
  }

  /** The Java schema API is held to the same rule: the check lives in the schema, not in the statement. */
  @Test
  void dropPropertyOfTheSchemaApiIsRefusedToo() {
    shadowingPair("INTEGER", "MIN 10");
    database.transaction(() -> insert("INSERT INTO T SET p = 5"));

    assertThatThrownBy(() -> database.getSchema().getType("T").dropProperty("p")).isInstanceOf(ValidationException.class);
    assertThat(database.getSchema().getType("T").existsProperty("p")).isTrue();
  }

  /** What nothing can violate is not read: a shadowed declaration with no constraint is dropped over any records. */
  @Test
  void dropPropertyIsAcceptedWhenTheShadowedDeclarationConstrainsNothing() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE PROPERTY T.p INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE S");
    database.command("sql", "CREATE PROPERTY S.p INTEGER");
    database.command("sql", "ALTER TYPE T SUPERTYPE +S");
    database.transaction(() -> insert("INSERT INTO T SET p = 5"));

    assertThatCode(() -> database.command("sql", "DROP PROPERTY T.p")).doesNotThrowAnyException();
    assertThat(database.getSchema().getType("T").existsProperty("p")).isFalse();
  }

  /** A type that has no super type declaring the name has nothing to start inheriting: dropped over any records, as before. */
  @Test
  void dropPropertyOfAPropertyThatShadowsNothingIsAcceptedOverAnyRecords() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE PROPERTY T.p INTEGER (MIN 10)");
    database.command("sql", "CREATE DOCUMENT TYPE S");
    database.command("sql", "CREATE PROPERTY S.q INTEGER (MIN 10)");
    database.command("sql", "ALTER TYPE T SUPERTYPE +S");
    database.transaction(() -> insert("INSERT INTO T SET p = 50, q = 50"));

    assertThatCode(() -> database.command("sql", "DROP PROPERTY T.p")).doesNotThrowAnyException();
    assertThat(database.getSchema().getType("T").existsProperty("p")).isFalse();
  }

  /** The records of the sub types of the type are held to what they start meeting, to any depth. */
  @Test
  void dropPropertyIsRefusedOverTheRecordsOfSubTypesToo() {
    shadowingPair("INTEGER", "MIN 10");
    database.command("sql", "CREATE DOCUMENT TYPE U EXTENDS T");
    database.command("sql", "CREATE DOCUMENT TYPE V EXTENDS U");
    final String[] violating = new String[1];
    database.transaction(() -> {
      insert("INSERT INTO T SET p = 20");
      insert("INSERT INTO U SET p = 30");
      violating[0] = insert("INSERT INTO V SET p = 1");
    });

    assertThatThrownBy(() -> database.command("sql", "DROP PROPERTY T.p"))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Cannot drop the property 'T.p': record " + violating[0] + " ");
    assertThat(database.getSchema().getType("T").existsProperty("p")).isTrue();

    database.transaction(() -> database.command("sql", "UPDATE V SET p = 11"));
    assertThatCode(() -> database.command("sql", "DROP PROPERTY T.p")).doesNotThrowAnyException();
  }

  /** A sub type that declares the property itself keeps its own declaration: its records do not start meeting the super type's. */
  @Test
  void dropPropertyDoesNotHoldTheRecordsOfASubTypeThatDeclaresThePropertyItself() {
    shadowingPair("INTEGER", "MIN 10");
    database.command("sql", "CREATE DOCUMENT TYPE U");
    database.command("sql", "CREATE PROPERTY U.p INTEGER");
    database.command("sql", "ALTER TYPE U SUPERTYPE +T");
    database.transaction(() -> {
      insert("INSERT INTO T SET p = 20");
      insert("INSERT INTO U SET p = 5");
    });

    assertThatCode(() -> database.command("sql", "DROP PROPERTY T.p")).doesNotThrowAnyException();

    assertThatCode(() -> database.transaction(() -> database.command("sql", "UPDATE U SET other = 2"))).doesNotThrowAnyException();
  }

  /** The refusal is asked before the indexes of FORCE go: refused, the property and its index are both still there. */
  @Test
  void dropPropertyForceRefusedLeavesTheIndexInPlace() {
    shadowingPair("INTEGER", "MIN 10");
    database.command("sql", "CREATE INDEX ON T (p) NOTUNIQUE");
    database.transaction(() -> insert("INSERT INTO T SET p = 5"));

    assertThatThrownBy(() -> database.command("sql", "DROP PROPERTY T.p FORCE")).isInstanceOf(ValidationException.class);

    assertThat(database.getSchema().getType("T").existsProperty("p")).isTrue();
    assertThat(database.getSchema().getType("T").getAllIndexes(false)).hasSize(1);
  }

  @Test
  void dropTypeOfAnIntermediateTypeIsRefusedOverViolatingRecords() {
    database.command("sql", "CREATE DOCUMENT TYPE M");
    database.command("sql", "CREATE PROPERTY M.p INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE S");
    database.command("sql", "CREATE PROPERTY S.p INTEGER (MIN 10)");
    database.command("sql", "ALTER TYPE M SUPERTYPE +S");
    database.command("sql", "CREATE DOCUMENT TYPE T EXTENDS M");
    final String[] violating = new String[1];
    database.transaction(() -> violating[0] = insert("INSERT INTO T SET p = 5"));

    assertThatThrownBy(() -> database.command("sql", "DROP TYPE M"))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Cannot drop the type 'M': its sub type 'T' would be linked directly to 'S'")
        .hasMessageContaining("record " + violating[0] + " ")
        .satisfies(e -> assertThat(((ValidationException) e).getKind()).isEqualTo(ValidationException.Kind.MIN));

    // nothing changed: M is still there, T is still under it, and the record can still be written
    assertThat(database.getSchema().existsType("M")).isTrue();
    assertThat(database.getSchema().getType("T").getSuperTypes()).extracting(DocumentType::getName).containsExactly("M");
    assertThatCode(() -> database.transaction(() -> database.command("sql", "UPDATE T SET other = 2"))).doesNotThrowAnyException();
  }

  @Test
  void dropTypeIsAcceptedOverConformingRecordsAndTheSuperTypeGovernsAfterwards() {
    database.command("sql", "CREATE DOCUMENT TYPE M");
    database.command("sql", "CREATE PROPERTY M.p INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE S");
    database.command("sql", "CREATE PROPERTY S.p INTEGER (MIN 10)");
    database.command("sql", "ALTER TYPE M SUPERTYPE +S");
    database.command("sql", "CREATE DOCUMENT TYPE T EXTENDS M");
    database.transaction(() -> insert("INSERT INTO T SET p = 15"));

    assertThatCode(() -> database.command("sql", "DROP TYPE M")).doesNotThrowAnyException();

    assertThat(database.getSchema().existsType("M")).isFalse();
    assertThat(database.getSchema().getType("T").getSuperTypes()).extracting(DocumentType::getName).containsExactly("S");
    assertThatCode(() -> database.transaction(() -> database.command("sql", "UPDATE T SET other = 2"))).doesNotThrowAnyException();
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO T SET p = 5")))
        .isInstanceOf(ValidationException.class);
  }

  /** Every type below the dropped one is asked, not only its direct sub types, and one that declares the property itself is not. */
  @Test
  void dropTypeAsksTheDeeperSubTypesAndSkipsTheOnesThatDeclareThePropertyThemselves() {
    database.command("sql", "CREATE DOCUMENT TYPE M");
    database.command("sql", "CREATE PROPERTY M.p INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE S");
    database.command("sql", "CREATE PROPERTY S.p INTEGER (MIN 10)");
    database.command("sql", "ALTER TYPE M SUPERTYPE +S");
    database.command("sql", "CREATE DOCUMENT TYPE T EXTENDS M");
    database.command("sql", "CREATE DOCUMENT TYPE V EXTENDS T");
    database.command("sql", "CREATE DOCUMENT TYPE W");
    database.command("sql", "CREATE PROPERTY W.p INTEGER");
    database.command("sql", "ALTER TYPE W SUPERTYPE +M");
    final String[] violating = new String[1];
    database.transaction(() -> {
      insert("INSERT INTO T SET p = 20");
      // W declares p itself: it keeps its own declaration whatever happens to M
      insert("INSERT INTO W SET p = 5");
      violating[0] = insert("INSERT INTO V SET p = 1");
    });

    assertThatThrownBy(() -> database.command("sql", "DROP TYPE M"))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Cannot drop the type 'M': ")
        .hasMessageContaining("record " + violating[0] + " ");
    assertThat(database.getSchema().existsType("M")).isTrue();

    database.transaction(() -> database.command("sql", "UPDATE V SET p = 11"));
    assertThatCode(() -> database.command("sql", "DROP TYPE M")).doesNotThrowAnyException();
  }

  /** The records of the dropped type go with it: they are not held to anything. */
  @Test
  void dropTypeDoesNotHoldTheRecordsOfTheDroppedTypeItself() {
    database.command("sql", "CREATE DOCUMENT TYPE M");
    database.command("sql", "CREATE PROPERTY M.p INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE S");
    database.command("sql", "CREATE PROPERTY S.p INTEGER (MIN 10)");
    database.command("sql", "ALTER TYPE M SUPERTYPE +S");
    database.command("sql", "CREATE DOCUMENT TYPE T EXTENDS M");
    database.transaction(() -> {
      insert("INSERT INTO M SET p = 5");
      insert("INSERT INTO T SET p = 15");
    });

    assertThatCode(() -> database.command("sql", "DROP TYPE M")).doesNotThrowAnyException();
    assertThat(database.getSchema().existsType("M")).isFalse();
  }

  /**
   * T extends A and S, which both declare p: a record of T is a record of both, so it is held to both declarations already (#14766),
   * and taking A out of T's super types cannot hand it one it was not held to. Removing a link only removes paths up the hierarchy,
   * so no stored record is read for it.
   */
  @Test
  void removeSuperTypeOfASiblingBranchNeverUnShadowsADeclaration() {
    database.command("sql", "CREATE DOCUMENT TYPE A");
    database.command("sql", "CREATE PROPERTY A.p INTEGER");
    database.command("sql", "CREATE DOCUMENT TYPE S");
    database.command("sql", "CREATE PROPERTY S.p INTEGER (MIN 10)");
    database.command("sql", "CREATE DOCUMENT TYPE T EXTENDS A, S");

    // the sibling branch S already governs the records of T: the violating record never gets in
    assertThatThrownBy(() -> database.transaction(() -> insert("INSERT INTO T SET p = 5"))).isInstanceOf(ValidationException.class);
    database.transaction(() -> insert("INSERT INTO T SET p = 12"));

    assertThatCode(() -> database.command("sql", "ALTER TYPE T SUPERTYPE -A")).doesNotThrowAnyException();
    assertThat(database.getSchema().getType("T").getSuperTypes()).extracting(DocumentType::getName).containsExactly("S");
    assertThatCode(() -> database.transaction(() -> database.command("sql", "UPDATE T SET other = 2"))).doesNotThrowAnyException();
  }

  /**
   * A diamond: T extends M and N, M extends S, and only M redeclares S.p. The path through N reaches S.p first, so the records of T
   * are already held to it, and dropping M.p hands them nothing new. A record of M itself is, and is read.
   */
  @Test
  void dropPropertyInADiamondHoldsOnlyTheRecordsThatDidNotMeetTheDeclarationAlready() {
    database.command("sql", "CREATE DOCUMENT TYPE S");
    database.command("sql", "CREATE PROPERTY S.p INTEGER (MIN 10)");
    database.command("sql", "CREATE DOCUMENT TYPE M");
    database.command("sql", "CREATE PROPERTY M.p INTEGER");
    database.command("sql", "ALTER TYPE M SUPERTYPE +S");
    database.command("sql", "CREATE DOCUMENT TYPE N EXTENDS S");
    database.command("sql", "CREATE DOCUMENT TYPE T EXTENDS M, N");

    // T meets S.p through N already
    assertThatThrownBy(() -> database.transaction(() -> insert("INSERT INTO T SET p = 5"))).isInstanceOf(ValidationException.class);
    final String[] violating = new String[1];
    database.transaction(() -> {
      insert("INSERT INTO T SET p = 15");
      violating[0] = insert("INSERT INTO M SET p = 5");
    });

    assertThatThrownBy(() -> database.command("sql", "DROP PROPERTY M.p"))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Cannot drop the property 'M.p': record " + violating[0] + " ")
        .hasMessageContaining("of 'S'");
    assertThat(database.getSchema().getType("M").existsProperty("p")).isTrue();

    database.transaction(() -> database.command("sql", "DELETE FROM M WHERE p = 5"));
    assertThatCode(() -> database.command("sql", "DROP PROPERTY M.p")).doesNotThrowAnyException();
  }

  /** A super type that shadows nothing is taken out over any records: what the type sees afterwards is a subset of what it saw. */
  @Test
  void removeSuperTypeThatShadowsNothingIsAcceptedOverAnyRecords() {
    database.command("sql", "CREATE DOCUMENT TYPE A");
    database.command("sql", "CREATE PROPERTY A.q INTEGER (MIN 10)");
    database.command("sql", "CREATE DOCUMENT TYPE S");
    database.command("sql", "CREATE PROPERTY S.p INTEGER (MIN 10)");
    database.command("sql", "CREATE DOCUMENT TYPE T EXTENDS A, S");
    database.transaction(() -> insert("INSERT INTO T SET p = 50, q = 50"));

    assertThatCode(() -> database.command("sql", "ALTER TYPE T SUPERTYPE -A")).doesNotThrowAnyException();
    assertThat(database.getSchema().getType("T").getSuperTypes()).extracting(DocumentType::getName).containsExactly("S");
  }

  /** A rename leaves the values under the old name, so the shadowing declaration is gone from the name its records hold. */
  @Test
  void renamePropertyOfAShadowingPropertyIsRefusedOverViolatingRecords() {
    shadowingPair("INTEGER", "MIN 10");
    final String[] violating = new String[1];
    database.transaction(() -> violating[0] = insert("INSERT INTO T SET p = 5"));

    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY T.p NAME q"))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Cannot rename the property 'T.p' to 'q': record " + violating[0] + " ")
        .hasMessageContaining("of 'S'");
    assertThat(database.getSchema().getType("T").existsProperty("p")).isTrue();
    assertThat(database.getSchema().getType("T").existsProperty("q")).isFalse();
    assertThatCode(() -> database.transaction(() -> database.command("sql", "UPDATE T SET other = 2"))).doesNotThrowAnyException();
  }

  @Test
  void renamePropertyOfAShadowingPropertyIsAcceptedOverConformingRecords() {
    shadowingPair("INTEGER", "MIN 10");
    database.transaction(() -> insert("INSERT INTO T SET p = 15"));

    assertThatCode(() -> database.command("sql", "ALTER PROPERTY T.p NAME q")).doesNotThrowAnyException();
    assertThat(database.getSchema().getType("T").existsProperty("q")).isTrue();
  }

  /** @return the RID of the record the INSERT created */
  private String insert(final String sql) {
    try (final ResultSet resultSet = database.command("sql", sql)) {
      return resultSet.next().getIdentity().orElseThrow().toString();
    }
  }
}
