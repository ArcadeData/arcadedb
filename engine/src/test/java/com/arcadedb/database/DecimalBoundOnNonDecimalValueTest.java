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
package com.arcadedb.database;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A DECIMAL property declared (or given a MIN / MAX) after records were written holds those records' values as DOUBLE, FLOAT or
 * integers. Saving such a record has to compare the value with the bound, not fail with a ClassCastException (issue #14469).
 * CREATE PROPERTY refuses the declaration over a DOUBLE or a FLOAT since #15826, so those are declared through the Java API, which does
 * not read the stored records: the state a database written before can hold.
 */
class DecimalBoundOnNonDecimalValueTest extends TestHelper {

  @Test
  void updateOfAnotherPropertyOverADoubleHeldByADecimalWithMax() {
    database.command("sql", "CREATE DOCUMENT TYPE T").close();
    database.transaction(() -> database.command("sql", "INSERT INTO T SET a = 1, h = 1.25").close());
    database.getSchema().getType("T").createProperty("h", Type.DECIMAL).setMax("4").setMin("1");

    database.transaction(() -> database.command("sql", "UPDATE T SET a = 2").close());

    assertThat(database.query("sql", "SELECT a FROM T").next().<Integer>getProperty("a")).isEqualTo(2);
  }

  @Test
  void integerHeldByADecimalWithBoundsStillSavesAndANewValueOverTheBoundIsRefused() {
    database.command("sql", "CREATE DOCUMENT TYPE T").close();
    database.transaction(() -> database.newDocument("T").set("a", 1).set("n", 7L).save());
    database.command("sql", "CREATE PROPERTY T.n DECIMAL (min 1, max 10)").close();

    database.transaction(() -> database.command("sql", "UPDATE T SET a = 2").close());
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE T SET n = 50").close()))
        .isInstanceOf(ValidationException.class);
  }

  @Test
  void floatHeldByADecimalWithOnlyAMinStillSaves() {
    database.command("sql", "CREATE DOCUMENT TYPE T").close();
    database.transaction(() -> database.newDocument("T").set("a", 1).set("f", 1.5f).save());
    database.getSchema().getType("T").createProperty("f", Type.DECIMAL).setMin("1");

    database.transaction(() -> database.command("sql", "UPDATE T SET a = 2").close());

    assertThat(database.query("sql", "SELECT a FROM T").next().<Integer>getProperty("a")).isEqualTo(2);
  }

  @Test
  void openCypherSetOfAnotherPropertyOverADoubleHeldByADecimalWithMax() {
    database.transaction(() -> database.command("opencypher", "CREATE (:C {a: 1, h: 1.25})").close());
    database.getSchema().getType("C").createProperty("h", Type.DECIMAL).setMax("4");

    database.transaction(() -> database.command("opencypher", "MATCH (c:C) SET c.a = 3").close());

    // a Cypher integer is a LONG
    assertThat(database.query("sql", "SELECT a FROM C").next().<Number>getProperty("a").longValue()).isEqualTo(3L);
  }

  /**
   * A schema written before a declaration was held to the stored records is loaded as it is, so a bound can sit over a value that
   * breaks it. The next save of the record refuses it as any other value beyond the bound, and the value is compared as a decimal.
   */
  @Test
  void aStoredValueBeyondABoundOfAnOlderSchemaIsRefusedAtTheNextSave() throws IOException {
    database.command("sql", "CREATE DOCUMENT TYPE Over").close();
    database.command("sql", "CREATE DOCUMENT TYPE Under").close();
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Over SET a = 1, n = 50").close();
      database.command("sql", "INSERT INTO Under SET a = 1, h = 0.5").close();
    });
    database.command("sql", "CREATE PROPERTY Over.n DECIMAL").close();
    database.getSchema().getType("Under").createProperty("h", Type.DECIMAL);

    // a bound the schema file declares is not held to the records it finds
    reopenWithTheSchemaFileEdited("Over", "n", property -> property.put("max", "10"));
    reopenWithTheSchemaFileEdited("Under", "h", property -> property.put("min", "1"));

    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE Over SET a = 2").close()))
        .isInstanceOfSatisfying(ValidationException.class, e -> assertThat(e.getKind()).isEqualTo(ValidationException.Kind.MAX));
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE Under SET a = 2").close()))
        .isInstanceOfSatisfying(ValidationException.class, e -> assertThat(e.getKind()).isEqualTo(ValidationException.Kind.MIN));
    assertThat(database.query("sql", "SELECT a FROM Over").next().<Integer>getProperty("a")).isEqualTo(1);
    assertThat(database.query("sql", "SELECT a FROM Under").next().<Integer>getProperty("a")).isEqualTo(1);
  }

  /** A NaN has no decimal at all: it is refused as a value of the wrong type, not with the NumberFormatException of its conversion. */
  @Test
  void aStoredNaNUnderADecimalBoundIsRefusedAsAWrongType() throws IOException {
    database.command("sql", "CREATE DOCUMENT TYPE Nan").close();
    database.transaction(() -> database.newDocument("Nan").set("a", 1).set("h", Double.NaN).save());
    database.command("sql", "CREATE PROPERTY Nan.h DOUBLE").close();

    reopenWithTheSchemaFileEdited("Nan", "h", property -> property.put("type", Type.DECIMAL.getName()).put("max", "4"));

    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "UPDATE Nan SET a = 2").close()))
        .isInstanceOfSatisfying(ValidationException.class, e -> assertThat(e.getKind()).isEqualTo(ValidationException.Kind.TYPE));
  }

  private void reopenWithTheSchemaFileEdited(final String typeName, final String propertyName, final Consumer<JSONObject> edit)
      throws IOException {
    database.close();
    final File schemaFile = new File(getDatabasePath(), "schema.json");
    final JSONObject root = new JSONObject(Files.readString(schemaFile.toPath(), StandardCharsets.UTF_8));
    edit.accept(root.getJSONObject("types").getJSONObject(typeName).getJSONObject("properties").getJSONObject(propertyName));
    Files.writeString(schemaFile.toPath(), root.toString(), StandardCharsets.UTF_8);
    database = factory.open();
  }
}
