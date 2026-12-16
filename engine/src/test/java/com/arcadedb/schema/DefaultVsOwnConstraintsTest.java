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
import com.arcadedb.database.MutableDocument;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.UnknownFunctionException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Level;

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

  @Test
  void createPropertyWithADefaultItsRegexpRefuses() {
    database.command("sql", "CREATE VERTEX TYPE V").close();
    assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY V.s STRING (regexp '[a-z]+', default 'ABC')")).hasMessageContaining(
        "own constraint");
    assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY V.s STRING (default 'ABC', regexp '[a-z]+')")).hasMessageContaining(
        "own constraint");
    assertThat(database.getSchema().getType("V").existsProperty("s")).isFalse();
    database.command("sql", "CREATE PROPERTY V.s STRING (regexp '[a-z]+', default 'abc')").close();
    database.transaction(() -> database.command("sql", "INSERT INTO V SET x = 1").close());
    assertThat(database.query("sql", "SELECT s FROM V").next().<String>getProperty("s")).isEqualTo("abc");
  }

  /** A default set through the API with a value, not a text, is the value every record gets: it is held to the bounds too. */
  @Test
  void aTypedDefaultSetThroughTheApiIsChecked() {
    final DocumentType type = database.getSchema().createDocumentType("D");
    final Property defaultFirst = type.createProperty("a", Type.INTEGER);
    defaultFirst.setDefaultValue(5);
    assertThatThrownBy(() -> defaultFirst.setMax("3")).isInstanceOf(SchemaException.class).hasMessageContaining("own constraint");
    assertThat(defaultFirst.getMax()).isNull();
    defaultFirst.setMax("5");

    final Property boundFirst = type.createProperty("b", Type.INTEGER);
    boundFirst.setMin("10");
    assertThatThrownBy(() -> boundFirst.setDefaultValue(5)).isInstanceOf(SchemaException.class).hasMessageContaining("own constraint");
    assertThat(boundFirst.getDefaultValue()).isNull();
    boundFirst.setDefaultValue(12);

    database.transaction(() -> {
      final MutableDocument saved = database.newDocument("D").save();
      assertThat(saved.getInteger("a")).isEqualTo(5);
      assertThat(saved.getInteger("b")).isEqualTo(12);
    });
  }

  /** An edge cannot be made from its type alone, which is no reason to leave its properties out of the check. */
  @Test
  void anEdgeTypeIsCheckedAsAnyOther() {
    database.command("sql", "CREATE VERTEX TYPE V").close();
    database.command("sql", "CREATE EDGE TYPE E").close();
    assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY E.k INTEGER (default 5, max 3)")).hasMessageContaining("own constraint");
    assertThat(database.getSchema().getType("E").existsProperty("k")).isFalse();

    database.command("sql", "CREATE PROPERTY E.k INTEGER (default 2, max 3)").close();
    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY E.k MIN 3")).hasMessageContaining("own constraint");
    database.transaction(() -> {
      final MutableVertex from = database.newVertex("V").save();
      final MutableVertex to = database.newVertex("V").save();
      assertThat(from.newEdge("E", to).getInteger("k")).isEqualTo(2);
    });
  }

  /** The call a default opens with is not the only one a record create resolves. */
  @Test
  void aCallToAnUnknownFunctionIsRefusedWhereverItIsInTheDefault() {
    database.command("sql", "CREATE VERTEX TYPE V").close();
    for (final String unknown : List.of("ifnull(null, now())", "1 + now()", "(now())", "upper(nosuchfunction())", "'a'.append(now())",
        "`nosuchlib.fn`()"))
      assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY V.t STRING (default " + unknown + ")")).as(unknown)
          .hasMessageContaining("does not exist");
    assertThat(database.getSchema().getType("V").existsProperty("t")).isFalse();

    // what a record create resolves is accepted in the same places
    database.command("sql", "CREATE PROPERTY V.a STRING (default ifnull(null, uuid()))").close();
    database.command("sql", "CREATE PROPERTY V.b STRING (default sysdate().format('yyyy'))").close();
    database.command("sql", "CREATE PROPERTY V.c LONG (default 1 + abs(-2))").close();
    database.transaction(() -> database.command("sql", "INSERT INTO V SET x = 1").close());
    final Result row = database.query("sql", "SELECT FROM V").next();
    assertThat(row.<String>getProperty("a")).isNotNull();
    assertThat(row.<String>getProperty("b")).hasSize(4);
    assertThat(row.<Long>getProperty("c")).isEqualTo(3L);
  }

  /**
   * Whatever the function lookup refuses the name with, the refusal leaves the schema as a SchemaException: `distinct` is refused
   * with an exception of its own, and the OrientDB importer keys its fallback off the type.
   */
  @Test
  void aRefusalOfTheLookupIsASchemaException() {
    final Property p = database.getSchema().createDocumentType("D").createProperty("s", Type.STRING);
    assertThatThrownBy(() -> p.setDefaultValue("distinct('a')")).isInstanceOf(SchemaException.class).hasMessageContaining("D.s");
    assertThatThrownBy(() -> p.setDefaultValue("nosuchfunction()")).isInstanceOf(SchemaException.class)
        .hasCauseInstanceOf(UnknownFunctionException.class);
    assertThat(p.getDefaultValue()).isNull();
  }

  /**
   * A default may call a function of a library: the library has to exist when the default is declared, as it has to when a record
   * is created. The schema file lists the types before the function libraries, so the lookup cannot run while it is read: it
   * would report, at every open, a default that works.
   */
  @Test
  void aLibraryFunctionIsLookedUpAtTheDeclarationAndNotAtTheLoad() {
    database.command("sql", "CREATE DOCUMENT TYPE D").close();
    assertThatThrownBy(() -> database.command("sql", "CREATE PROPERTY D.n INTEGER (default `lib14482.one`())")).hasMessageContaining(
        "does not exist");
    assertThat(database.getSchema().getType("D").existsProperty("n")).isFalse();

    database.command("sql", "DEFINE FUNCTION lib14482.one 'SELECT 1 AS result' LANGUAGE sql").close();
    database.command("sql", "CREATE PROPERTY D.n INTEGER (default `lib14482.one`())").close();
    database.transaction(() -> assertThat(database.newDocument("D").save().getInteger("n")).isEqualTo(1));

    final List<String> warnings = new ArrayList<>();
    final Logger previous = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new CapturingLogger(warnings));
    try {
      reopenDatabase();
    } finally {
      LogManager.instance().setLogger(previous);
    }
    assertThat(warnings).noneSatisfy(w -> assertThat(w).contains("D.n"));
    assertThat(database.getSchema().getType("D").getProperty("n").getDefaultValueDefinition()).isEqualTo("`lib14482.one`()");
    database.transaction(() -> assertThat(database.newDocument("D").save().getInteger("n")).isEqualTo(1));
  }

  /**
   * A database written before the rule may hold every one of these pairs. It must still open, and each pair must be repairable one
   * attribute at a time: clearing a bound asks nothing, and a bound that disagrees with the default does not stand in the way of
   * changing another.
   */
  @Test
  void aSchemaWrittenBeforeTheRuleStillOpensAndCanBeRepaired() throws IOException {
    database.command("sql", "CREATE DOCUMENT TYPE L").close();
    database.command("sql", "CREATE PROPERTY L.k INTEGER").close();
    database.command("sql", "CREATE PROPERTY L.s STRING").close();
    database.command("sql", "CREATE PROPERTY L.t DATETIME").close();
    database.close();

    final File schemaFile = new File(getDatabasePath(), LocalSchema.SCHEMA_FILE_NAME);
    final JSONObject root = new JSONObject(Files.readString(schemaFile.toPath(), StandardCharsets.UTF_8));
    final JSONObject properties = root.getJSONObject("types").getJSONObject("L").getJSONObject("properties");
    properties.getJSONObject("k").put("default", "5").put("max", "3").put("min", "10");
    properties.getJSONObject("s").put("default", "'ABC'").put("regexp", "[a-z]+");
    properties.getJSONObject("t").put("default", "now()");
    Files.writeString(schemaFile.toPath(), root.toString(), StandardCharsets.UTF_8);

    database = factory.open();
    final DocumentType type = database.getSchema().getType("L");
    assertThat(type.getProperty("k").getDefaultValueDefinition()).isEqualTo("5");
    assertThat(type.getProperty("k").getMax()).isEqualTo("3");
    assertThat(type.getProperty("k").getMin()).isEqualTo("10");
    assertThat(type.getProperty("s").getRegexp()).isEqualTo("[a-z]+");
    assertThat(type.getProperty("t").getDefaultValueDefinition()).isEqualTo("now()");
    // every record create is refused, by whichever of the three properties is reached first
    assertThatThrownBy(() -> database.transaction(() -> database.newDocument("L").save())).hasMessageContaining("'L.");

    // declaring the same pair again is refused: the load accepted it without the check
    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY L.k DEFAULT 5")).hasMessageContaining("own constraint");
    assertThatThrownBy(() -> database.command("sql", "ALTER PROPERTY L.t DEFAULT now()")).hasMessageContaining("does not exist");

    // the MIN still refuses the default, and that is not what is being changed
    database.command("sql", "ALTER PROPERTY L.k MAX null").close();
    database.command("sql", "ALTER PROPERTY L.k MAX 100").close();
    database.command("sql", "ALTER PROPERTY L.k MIN null").close();
    database.command("sql", "ALTER PROPERTY L.s DEFAULT 'abc'").close();
    database.command("sql", "ALTER PROPERTY L.t DEFAULT sysdate()").close();

    database.transaction(() -> {
      final MutableDocument saved = database.newDocument("L").save();
      assertThat(saved.getInteger("k")).isEqualTo(5);
      assertThat(saved.getString("s")).isEqualTo("abc");
      assertThat(saved.get("t")).isNotNull();
    });
  }

  private static final class CapturingLogger implements Logger {
    private final List<String> warnings;

    private CapturingLogger(final List<String> warnings) {
      this.warnings = warnings;
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
        final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5, final Object arg6, final Object arg7,
        final Object arg8, final Object arg9, final Object arg10, final Object arg11, final Object arg12, final Object arg13,
        final Object arg14, final Object arg15, final Object arg16, final Object arg17) {
      log(requester, level, message, exception, context,
          new Object[] { arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10, arg11, arg12, arg13, arg14, arg15, arg16, arg17 });
    }

    @Override
    public synchronized void log(final Object requester, final Level level, final String message, final Throwable exception,
        final String context, final Object... args) {
      if (level == Level.WARNING && message != null)
        warnings.add(args == null || args.length == 0 ? message : String.format(message, args));
    }

    @Override
    public void flush() {
    }
  }
}
