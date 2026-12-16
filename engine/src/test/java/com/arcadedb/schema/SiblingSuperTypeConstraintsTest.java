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
import com.arcadedb.database.DocumentValidator;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.query.sql.executor.ResultSet;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

import java.util.Set;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * #14766: when two super types declare the same property name with the same type, the records of the sub type were validated against
 * the declaration of the first super type in the lineage only: the polymorphic properties were a set by {@code equals()}, where two
 * declarations of one name and kind are one. A record of the sub type is a record of both super types and is now held to both. A
 * declaration a type below it redeclares stays shadowed by the redeclaration (#12030, #13177).
 */
class SiblingSuperTypeConstraintsTest extends TestHelper {

  private void createSiblings() {
    database.command("sql", "CREATE VERTEX TYPE P");
    database.command("sql", "CREATE PROPERTY P.p INTEGER (MAX 30)");
    database.command("sql", "CREATE PROPERTY P.r STRING");
    database.command("sql", "CREATE VERTEX TYPE Q");
    database.command("sql", "CREATE PROPERTY Q.p INTEGER (MIN 20)");
    database.command("sql", "CREATE PROPERTY Q.r STRING (MANDATORY true, NOTNULL true)");
  }

  @Test
  void bothSuperTypesHoldTheRecordsWhateverTheOrderTheyAreListedIn() {
    createSiblings();
    database.command("sql", "CREATE VERTEX TYPE C EXTENDS P, Q");
    database.command("sql", "CREATE VERTEX TYPE C2 EXTENDS Q, P");

    for (final String type : new String[] { "C", "C2" }) {
      assertThat(database.getSchema().getType(type).getPolymorphicProperties()).as(type).hasSize(4);

      // Q's MIN 20
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO " + type + " SET p = 5, r = 'x'")))
          .as(type).isInstanceOf(ValidationException.class).hasMessageContaining("is less than 20");
      // P's MAX 30
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO " + type + " SET p = 35, r = 'x'")))
          .as(type).isInstanceOf(ValidationException.class).hasMessageContaining("is greater than 30");
      // Q's MANDATORY r
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO " + type + " SET p = 25")))
          .as(type).isInstanceOf(ValidationException.class).hasMessageContaining("is mandatory");
      // Q's NOTNULL r
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO " + type + " SET p = 25, r = null")))
          .as(type).isInstanceOf(ValidationException.class);

      assertThatCode(() -> database.transaction(() -> database.command("sql", "INSERT INTO " + type + " SET p = 25, r = 'x'")))
          .as(type).doesNotThrowAnyException();
    }

    // every record a query of Q returns meets Q's declaration
    assertThat(database.query("sql", "SELECT count(*) AS n FROM Q WHERE p >= 20 AND r IS NOT NULL").next().<Long>getProperty("n"))
        .isEqualTo(2L);
    assertThat(database.query("sql", "SELECT count(*) AS n FROM Q").next().<Long>getProperty("n")).isEqualTo(2L);
  }

  @Test
  void openCypherMultiLabelNodesAreHeldToEveryLabel() {
    createSiblings();

    for (final String labels : new String[] { "P:Q", "Q:P" }) {
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "CREATE (n:" + labels + " {p: 5, r: 'x'})")))
          .as(labels).hasStackTraceContaining("is less than 20");
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "CREATE (n:" + labels + " {p: 35, r: 'x'})")))
          .as(labels).hasStackTraceContaining("is greater than 30");
      // openCypher leaves a null property out: the NOTNULL of the second label is asked before the write
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "CREATE (n:" + labels + " {p: 25, r: null})")))
          .as(labels).hasStackTraceContaining("cannot be null");
      assertThatCode(() -> database.transaction(() -> database.command("opencypher", "CREATE (n:" + labels + " {p: 25, r: 'x'})")))
          .as(labels).doesNotThrowAnyException();
    }
  }

  @Test
  void aNullWrittenByOpenCypherIsRefusedByTheNotNullOfTheSecondSuperType() {
    database.command("sql", "CREATE VERTEX TYPE A");
    database.command("sql", "CREATE PROPERTY A.n STRING");
    database.command("sql", "CREATE VERTEX TYPE B");
    database.command("sql", "CREATE PROPERTY B.n STRING (NOTNULL true)");
    database.command("sql", "CREATE VERTEX TYPE AB EXTENDS A, B");

    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "CREATE (x:A:B {n: null})")))
        .hasStackTraceContaining("cannot be null");
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO AB SET n = null")))
        .isInstanceOf(ValidationException.class);
    assertThatCode(() -> database.transaction(() -> database.command("opencypher", "CREATE (x:A:B {n: 'v'})")))
        .doesNotThrowAnyException();
  }

  @Test
  void aRedeclarationBelowTheSuperTypeStillShadowsIt() {
    database.command("sql", "CREATE DOCUMENT TYPE S");
    database.command("sql", "CREATE PROPERTY S.p INTEGER (MIN 10)");
    // T redeclares p itself
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE PROPERTY T.p INTEGER");
    database.command("sql", "ALTER TYPE T SUPERTYPE +S");
    // U inherits M's redeclaration, which sits between it and S
    database.command("sql", "CREATE DOCUMENT TYPE M");
    database.command("sql", "CREATE PROPERTY M.p INTEGER");
    database.command("sql", "ALTER TYPE M SUPERTYPE +S");
    database.command("sql", "CREATE DOCUMENT TYPE U EXTENDS M");

    assertThat(database.getSchema().getType("T").getPolymorphicProperties()).hasSize(1);
    assertThat(database.getSchema().getType("U").getPolymorphicProperties()).hasSize(1);
    assertThatCode(() -> database.transaction(() -> {
      database.command("sql", "INSERT INTO T SET p = 5");
      database.command("sql", "INSERT INTO U SET p = 5");
    })).doesNotThrowAnyException();
  }

  @Test
  void aDeclarationReachedThroughAnotherBranchIsNotShadowedByARedeclarationOnTheFirst() {
    database.command("sql", "CREATE DOCUMENT TYPE Z");
    database.command("sql", "CREATE PROPERTY Z.p INTEGER (MIN 10)");
    // P redeclares p, Q inherits Z's: a record of C is a record of Q, which is held to Z.p
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.p INTEGER");
    database.command("sql", "ALTER TYPE P SUPERTYPE +Z");
    database.command("sql", "CREATE DOCUMENT TYPE Q EXTENDS Z");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P, Q");

    assertThatCode(() -> database.transaction(() -> database.command("sql", "INSERT INTO P SET p = 5"))).doesNotThrowAnyException();
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO C SET p = 5")))
        .isInstanceOf(ValidationException.class).hasMessageContaining("is less than 10");
    assertThatCode(() -> database.transaction(() -> database.command("sql", "INSERT INTO C SET p = 15"))).doesNotThrowAnyException();
  }

  /** The stored records are held to the sibling's declaration when the second super type is linked, as the write path holds them. */
  @Test
  void linkingTheSecondSuperTypeChecksTheStoredRecordsAgainstItsDeclaration() {
    createSiblings();
    database.command("sql", "CREATE VERTEX TYPE C EXTENDS P");
    database.command("sql", "CREATE VERTEX TYPE D EXTENDS C");
    database.transaction(() -> database.command("sql", "INSERT INTO D SET p = 5, r = 'x'"));

    assertThatThrownBy(() -> database.command("sql", "ALTER TYPE C SUPERTYPE +Q"))
        .isInstanceOf(ValidationException.class).hasMessageContaining("violates the properties it would inherit");
    assertThat(database.getSchema().getType("C").getSuperTypes()).extracting(DocumentType::getName).containsExactly("P");

    database.transaction(() -> database.command("sql", "UPDATE D SET p = 25"));
    assertThatCode(() -> database.command("sql", "ALTER TYPE C SUPERTYPE +Q")).doesNotThrowAnyException();
    assertThatCode(() -> database.transaction(() -> database.command("sql", "UPDATE D SET other = 1"))).doesNotThrowAnyException();
  }

  // Regression: #14766
  /** The MANDATORY of the second super type is now enforced, so its DEFAULT has to fill the value in, as it does for its own records. */
  @Test
  void theDefaultOfTheSecondSuperTypeFillsInTheValueItsMandatoryAsksFor() {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.r STRING");
    database.command("sql", "CREATE DOCUMENT TYPE Q");
    database.command("sql", "CREATE PROPERTY Q.r STRING (MANDATORY true, DEFAULT 'x')");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P, Q");

    database.transaction(() -> {
      database.command("sql", "INSERT INTO Q SET p = 1");
      database.command("sql", "INSERT INTO C SET p = 2");
      database.newDocument("C").set("p", 3).save();
    });

    assertThat(database.query("sql", "SELECT FROM C ORDER BY p").stream().map(r -> r.<String>getProperty("r")).toList())
        .containsExactly("x", "x");
    assertThat(database.query("sql", "SELECT FROM Q WHERE r = 'x'").stream().count()).isEqualTo(3L);

    // UPDATE ... APPLY DEFAULTS fills an explicit null in from the same declaration
    database.command("sql", "CREATE DOCUMENT TYPE P2");
    database.command("sql", "CREATE PROPERTY P2.s STRING");
    database.command("sql", "CREATE DOCUMENT TYPE Q2");
    database.command("sql", "CREATE PROPERTY Q2.s STRING (DEFAULT 'y')");
    database.command("sql", "CREATE DOCUMENT TYPE C2 EXTENDS P2, Q2");
    database.transaction(() -> database.command("sql", "INSERT INTO C2 SET s = null"));
    database.transaction(() -> database.command("sql", "UPDATE C2 SET k = 1 APPLY DEFAULTS"));
    assertThat(database.query("sql", "SELECT s FROM C2").next().<String>getProperty("s")).isEqualTo("y");
  }

  // Regression: #14766
  /**
   * The value a deferred restore writes to a READONLY property is remembered for the commit (#12612). The commit now checks the READONLY
   * of the second super type too, so the value has to be remembered when that declaration is the READONLY one.
   */
  @Test
  void aReadonlyOfTheSecondSuperTypeAllowsTheValueADeferredRestoreWrote() {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE PROPERTY P.w STRING");
    database.command("sql", "CREATE DOCUMENT TYPE Q");
    database.command("sql", "CREATE PROPERTY Q.w STRING (READONLY true)");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P, Q");

    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("C").set("w", "1").save().getIdentity());

    // the READONLY of Q is enforced on C's records
    assertThatThrownBy(() -> database.transaction(() -> database.lookupByRID(rid[0], true).asDocument().modify().set("w", "2").save()))
        .isInstanceOf(ValidationException.class).hasMessageContaining("immutable");

    database.transaction(() -> {
      final MutableDocument d = database.lookupByRID(rid[0], true).asDocument().modify().set("w", "777");
      try (final DocumentValidator.ReadonlyDeferral ignored = DocumentValidator.deferReadonlyChecks(d, Set.of("w"))) {
        d.save();
      }
      d.set("other", 1).save();
    });

    assertThat(database.lookupByRID(rid[0], true).asDocument().getString("w")).isEqualTo("777");
  }

  /*
   * A type's own declaration of a property shadows the declaration of the same name of a super type that a
   * walk up meets only past it (#14766), so its records are not held to the super type's MIN, MAX, REGEXP, MANDATORY or NOTNULL. Taking
   * the shadowing declaration away ({@code DROP PROPERTY} of it, {@code DROP TYPE} of the intermediate type that holds it,
   * {@code ALTER PROPERTY ... NAME} of it) was accepted over records that violate the declaration they then start meeting, and every
   * later write to such a record failed, including updates that do not touch the property. Each of them is refused now, naming the
   * first violating record and changing nothing, as {@code CREATE PROPERTY} and {@code ALTER PROPERTY} are over stored records (#8943,
   * #9112) and {@code ALTER TYPE ... SUPERTYPE +} is (#12030). {@code ALTER TYPE ... SUPERTYPE -} only removes paths up the hierarchy,
   * so it never hands a record a declaration it was not held to.
   */

  /** T.p has no constraint, S.p has the one under test, and T extends S: T.p shadows S.p. */
  private void shadowingPair(final String propertyType, final String constraint) {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE PROPERTY T.p " + propertyType);
    database.command("sql", "CREATE DOCUMENT TYPE S");
    database.command("sql", "CREATE PROPERTY S.p " + propertyType + " (" + constraint + ")");
    database.command("sql", "ALTER TYPE T SUPERTYPE +S");
  }

  // Regression: #13177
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

  // Regression: #13177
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

  // Regression: #13177
  /** The Java schema API is held to the same rule: the check lives in the schema, not in the statement. */
  @Test
  void dropPropertyOfTheSchemaApiIsRefusedToo() {
    shadowingPair("INTEGER", "MIN 10");
    database.transaction(() -> insert("INSERT INTO T SET p = 5"));

    assertThatThrownBy(() -> database.getSchema().getType("T").dropProperty("p")).isInstanceOf(ValidationException.class);
    assertThat(database.getSchema().getType("T").existsProperty("p")).isTrue();
  }

  // Regression: #13177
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

  // Regression: #13177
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

  // Regression: #13177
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

  // Regression: #13177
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

  // Regression: #13177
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

  // Regression: #13177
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

  // Regression: #13177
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

  // Regression: #13177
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

  // Regression: #13177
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

  // Regression: #13177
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

  // Regression: #13177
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

  // Regression: #13177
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

  // Regression: #13177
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

  // Regression: #13177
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
