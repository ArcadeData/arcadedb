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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15506: a {@code CREATE CONSTRAINT ... IS TYPED} refused for a stored value it does not hold must leave the schema as it
 * found it. With a uniqueness constraint already on the property (whose index keys the undeclared property as text), the undo
 * could not drop the property the statement declared, because the index used it: the declaration stayed, it was listed as a type
 * constraint, and every later write was converted to it ({@code 3.5} stored as {@code 3}).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CypherFailedTypedConstraintRollbackIssue15506Test extends TestHelper {

  @Test
  void aRefusedTypeConstraintOverAUniquePropertyLeavesNothingBehind() {
    database.transaction(() -> {
      database.command("opencypher", "CREATE (n:PCFinalR {v: 2.1})").close();
      database.command("opencypher", "CREATE (n:PCFinalR {v: 2.9})").close();
    });
    database.command("opencypher", "CREATE CONSTRAINT cFinalUniqueR FOR (n:PCFinalR) REQUIRE n.v IS UNIQUE").close();

    assertThatThrownBy(() -> database.command("opencypher", "CREATE CONSTRAINT cFinalTypedR FOR (n:PCFinalR) REQUIRE n.v IS TYPED INTEGER")
        .close()).satisfies(e -> assertThat(ErrorCategory.classifiedCause(e)).isInstanceOf(ValidationException.class)
        .hasMessageContaining("Cannot require PCFinalR.v IS :: INTEGER").hasNoSuppressedExceptions());

    final DocumentType type = database.getSchema().getType("PCFinalR");
    assertThat(type.existsProperty("v")).isFalse();
    assertThat(constraintNames()).containsExactly("cFinalUniqueR");

    // the write is not converted to the refused type, and the unique index still serves the property
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", "CREATE (n:PCFinalR {v: 3.5}) RETURN n.v AS v")) {
        assertThat(rs.next().<Object>getProperty("v")).isEqualTo(3.5);
      }
    });
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "CREATE (n:PCFinalR {v: 3.5})").close()))
        .hasMessageContaining("Duplicated key");
  }

  @Test
  void aRefusedRetypeOfAUniquePropertyPutsTheDeclarationBack() {
    database.command("sql", "CREATE VERTEX TYPE PCRetype").close();
    database.command("sql", "CREATE PROPERTY PCRetype.v DOUBLE").close();
    database.transaction(() -> database.command("opencypher", "CREATE (n:PCRetype {v: 2.1})").close());
    database.command("opencypher", "CREATE CONSTRAINT cRetypeUnique FOR (n:PCRetype) REQUIRE n.v IS UNIQUE").close();
    // the SQL declaration is listed as a type constraint of its own
    final List<String> before = constraintNames();

    assertThatThrownBy(() -> database.command("opencypher", "CREATE CONSTRAINT cRetypeTyped FOR (n:PCRetype) REQUIRE n.v IS TYPED INTEGER")
        .close()).satisfies(e -> assertThat(ErrorCategory.classifiedCause(e)).isInstanceOf(ValidationException.class)
        .hasNoSuppressedExceptions());

    assertThat(database.getSchema().getType("PCRetype").getProperty("v").getType().name()).isEqualTo("DOUBLE");
    assertThat(constraintNames()).isEqualTo(before);
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", "CREATE (n:PCRetype {v: 3.5}) RETURN n.v AS v")) {
        assertThat(rs.next().<Object>getProperty("v")).isEqualTo(3.5);
      }
    });
  }

  /**
   * The check made before the declaration reads a stored value as the declaration will: text stored before a DURATION is declared is
   * read as the duration it spells, so it conforms, while text that spells none stays text and is refused.
   */
  @Test
  void storedTextIsReadAsTheDeclaredTypeConvertsIt() {
    database.transaction(() -> database.command("opencypher", "CREATE (n:PCDuration {p: 'P1D'})").close());
    database.command("opencypher", "CREATE CONSTRAINT cDurationTyped FOR (n:PCDuration) REQUIRE n.p IS TYPED DURATION").close();
    assertThat(database.getSchema().getType("PCDuration").getProperty("p").getType().name()).isEqualTo("DURATION");

    // a week date, which only the Cypher datetime parser reads, is read as the declared ZONED DATETIME reads it
    database.transaction(() -> database.command("opencypher", "CREATE (n:PCZoned {p: '2024-W01-1T12:00:00Z'})").close());
    database.command("opencypher", "CREATE CONSTRAINT cZonedTyped FOR (n:PCZoned) REQUIRE n.p IS TYPED ZONED DATETIME").close();
    assertThat(database.getSchema().getType("PCZoned").getProperty("p").getType().name()).isEqualTo("ZONED_DATETIME");

    // digit-only text is no datetime text for the declared type either: it stays text, and is refused
    database.transaction(() -> database.command("opencypher", "CREATE (n:PCZonedYear {p: '2024'})").close());
    assertThatThrownBy(() -> database.command("opencypher", "CREATE CONSTRAINT cZonedYear FOR (n:PCZonedYear) REQUIRE n.p IS TYPED ZONED DATETIME")
        .close()).satisfies(e -> assertThat(ErrorCategory.classifiedCause(e)).isInstanceOf(ValidationException.class));

    database.transaction(() -> database.command("opencypher", "CREATE (n:PCDurationBad {p: 'not a duration'})").close());
    assertThatThrownBy(() -> database.command("opencypher", "CREATE CONSTRAINT cDurationBad FOR (n:PCDurationBad) REQUIRE n.p IS TYPED DURATION")
        .close()).satisfies(e -> assertThat(ErrorCategory.classifiedCause(e)).isInstanceOf(ValidationException.class));
    assertThat(database.getSchema().getType("PCDurationBad").existsProperty("p")).isFalse();
  }

  private List<String> constraintNames() {
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "SHOW CONSTRAINTS YIELD name RETURN name ORDER BY name")) {
      while (rs.hasNext())
        names.add(rs.next().getProperty("name"));
    }
    return names;
  }
}
