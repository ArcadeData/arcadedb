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
import com.arcadedb.exception.SchemaException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A literal DEFAULT that the property's own MIN, MAX or REGEXP refuses, and a DEFAULT that calls a function that does not exist, would
 * fail every record create that leaves the property out. They are refused at the declaration, in whatever order the attributes come.
 */
class DefaultVsOwnConstraintsTest extends TestHelper {

  @Test
  void createPropertyWithADefaultOverItsMax() {
    database.command("sql", "CREATE VERTEX TYPE V").close();
    assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY V.k INTEGER (default 5, max 3)")).hasMessageContaining("own constraint");
    assertThat(database.getSchema().getType("V").existsProperty("k")).isFalse();
  }

  @Test
  void alterBoundOrPatternAgainstTheDefault() {
    database.command("sql", "CREATE VERTEX TYPE V").close();
    database.command("sql", "CREATE PROPERTY V.k INTEGER (default 0)").close();
    database.command("sql", "CREATE PROPERTY V.s STRING (default 'ABC')").close();
    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY V.k MIN 1")).hasMessageContaining("own constraint");
    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY V.s MAX 2")).hasMessageContaining("own constraint");
    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY V.s REGEXP '[a-z]+'")).hasMessageContaining("own constraint");
    assertThat(database.getSchema().getType("V").getProperty("k").getMin()).isNull();
    assertThat(database.getSchema().getType("V").getProperty("s").getMax()).isNull();
    assertThat(database.getSchema().getType("V").getProperty("s").getRegexp()).isNull();
    // a bound the default satisfies is still accepted, and so is a record that relies on the default
    database.command("sql", "ALTER PROPERTY V.k MAX 10").close();
    assertThat(database.getSchema().getType("V").getProperty("k").getMax()).isEqualTo("10");
  }

  @Test
  void alterDefaultAgainstTheBound() {
    database.command("sql", "CREATE VERTEX TYPE V").close();
    database.command("sql", "CREATE PROPERTY V.k INTEGER (max 3)").close();
    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY V.k DEFAULT 5")).hasMessageContaining("own constraint");
    database.command("sql", "ALTER PROPERTY V.k DEFAULT 2").close();
    database.transaction(() -> database.command("sql", "INSERT INTO V SET x = 1").close());
    assertThat(database.query("sql", "SELECT k FROM V").next().<Integer>getProperty("k")).isEqualTo(2);
  }

  @Test
  void defaultCallingAnUnknownFunctionIsRefusedAndKnownOnesStay() {
    database.command("sql", "CREATE VERTEX TYPE V").close();
    assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY V.t DATETIME (default now())")).hasMessageContaining("does not exist");
    database.command("sql", "CREATE PROPERTY V.t DATETIME (default sysdate())").close();
    database.command("sql", "CREATE PROPERTY V.u STRING (default uuid())").close();
    database.transaction(() -> database.command("sql", "INSERT INTO V SET x = 1").close());
    assertThat(database.query("sql", "SELECT FROM V").next().<Object>getProperty("t")).isNotNull();
  }

  @Test
  void javaApiRefusesTheSameWay() {
    final DocumentType type = database.getSchema().createDocumentType("D");
    final Property p = type.createProperty("n", Type.INTEGER);
    p.setMax("3");
    assertThatThrownBy(() -> p.setDefaultValue("7")).isInstanceOf(SchemaException.class);
  }
}
