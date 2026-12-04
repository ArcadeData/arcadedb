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
import org.junit.jupiter.api.Test;

import java.util.Set;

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
}
