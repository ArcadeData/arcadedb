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
import com.arcadedb.exception.SchemaException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code LET d = INSERT INTO $t SET ...} resolves the type from the variable: a variable that holds something other than text was cast
 * to String (ClassCastException); it is read as the name of a type, which the schema answers as one that does not exist.
 */
class InsertIntoVariableTargetTest extends TestHelper {

  @Test
  void aVariableThatHoldsANumberIsNotATypeName() {
    database.getSchema().createDocumentType("Rec");

    for (final String value : new String[] { "5", "[1, 2]", "{'a': 1}", "true" })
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
}
