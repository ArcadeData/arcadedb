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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.SchemaException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code LET d = INSERT INTO $t SET ...}, {@code CREATE VERTEX $t} and {@code CREATE EDGE $t} resolve the type from the variable
 * (issue #14836): a variable that holds something other than text is read as the name of a type, which the schema answers as one
 * that does not exist, and an undefined variable is refused naming it.
 */
class InsertIntoVariableTargetTest extends TestHelper {
  private static final String[] NOT_A_TYPE_NAME = { "5", "[1, 2]", "{'a': 1}", "true" };

  @Test
  void aVariableThatHoldsANumberIsNotATypeName() {
    database.getSchema().createDocumentType("Rec");

    for (final String value : NOT_A_TYPE_NAME)
      assertThatThrownBy(() -> database.command("sqlscript", "LET docType = " + value + "; LET d = INSERT INTO $docType SET id = 1; RETURN $d;").close())
          .as(value).isInstanceOf(SchemaException.class);
  }

  @Test
  void aVariableThatHoldsATypeNameStillWorks() {
    database.getSchema().createDocumentType("Rec");

    database.transaction(() -> database.command("sqlscript", "LET docType = 'Rec'; LET d = INSERT INTO $docType SET id = 98; RETURN $d;").close());

    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM Rec WHERE id = 98")) {
      assertThat(rs.next().<Number>getProperty("c").intValue()).isEqualTo(1);
    }
  }

  @Test
  void createVertexOnAVariableThatHoldsNoTypeName() {
    database.getSchema().createVertexType("V1");

    for (final String value : NOT_A_TYPE_NAME)
      assertThatThrownBy(() -> database.command("sqlscript", "LET t = " + value + "; LET v = CREATE VERTEX $t SET id = 1; RETURN $v;").close())
          .as(value).isInstanceOf(SchemaException.class);

    database.transaction(() -> database.command("sqlscript", "LET t = 'V1'; LET v = CREATE VERTEX $t SET id = 7; RETURN $v;").close());
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM V1 WHERE id = 7")) {
      assertThat(rs.next().<Number>getProperty("c").intValue()).isEqualTo(1);
    }
  }

  @Test
  void createEdgeOnAVariableThatHoldsNoTypeName() {
    database.getSchema().createVertexType("V1");
    database.getSchema().createEdgeType("E1");
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX V1 SET id = 1").close();
      database.command("sql", "CREATE VERTEX V1 SET id = 2").close();
    });

    for (final String value : NOT_A_TYPE_NAME)
      assertThatThrownBy(() -> database.command("sqlscript",
          "LET t = " + value + "; LET e = CREATE EDGE $t FROM (SELECT FROM V1 WHERE id = 1) TO (SELECT FROM V1 WHERE id = 2); RETURN $e;")
          .close()).as(value).isInstanceOf(SchemaException.class);

    database.transaction(() -> database.command("sqlscript",
        "LET t = 'E1'; LET e = CREATE EDGE $t FROM (SELECT FROM V1 WHERE id = 1) TO (SELECT FROM V1 WHERE id = 2); RETURN $e;").close());
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM E1")) {
      assertThat(rs.next().<Number>getProperty("c").intValue()).isEqualTo(1);
    }
  }

  @Test
  void anUndefinedVariableIsRefusedNamingIt() {
    database.getSchema().createDocumentType("Rec");
    database.getSchema().createVertexType("V1");
    database.getSchema().createEdgeType("E1");
    database.transaction(() -> database.command("sql", "CREATE VERTEX V1 SET id = 1").close());

    assertThatThrownBy(() -> database.command("sqlscript", "LET d = INSERT INTO $missing SET id = 1; RETURN $d;").close())
        .isInstanceOf(CommandSemanticException.class).hasMessageContaining("$missing");
    assertThatThrownBy(() -> database.command("sqlscript", "LET v = CREATE VERTEX $missing SET id = 1; RETURN $v;").close())
        .isInstanceOf(CommandSemanticException.class).hasMessageContaining("$missing");
    assertThatThrownBy(() -> database.command("sqlscript",
        "LET e = CREATE EDGE $missing FROM (SELECT FROM V1 WHERE id = 1) TO (SELECT FROM V1 WHERE id = 1); RETURN $e;").close())
        .isInstanceOf(CommandSemanticException.class).hasMessageContaining("$missing");
  }

  @Test
  void countStarFromAVariableThatHoldsNoTypeName() {
    database.getSchema().createDocumentType("Rec");

    // the hardwired count(*) step is not planned for a $variable target (#9049): the variable is evaluated as a value
    for (final String value : NOT_A_TYPE_NAME)
      database.command("sqlscript", "LET t = " + value + "; SELECT count(*) AS c FROM $t;").close();
  }
}
