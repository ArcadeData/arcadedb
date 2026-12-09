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
package com.arcadedb.function;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.function.java.JavaClassFunctionLibraryDefinition;
import com.arcadedb.function.sql.SQLFunctionDefinition;
import com.arcadedb.function.sql.SQLFunctionLibraryDefinition;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A name the engine answers itself ({@code util.md5}, {@code text.indexOf}, {@code vector.magnitude}) is always the built-in:
 * a user-defined function of a library with the same name is refused when it is defined, skipped when a schema holding it is
 * loaded, and never reached by a call even if one is already registered in memory.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class BuiltInFunctionNameResolutionTest extends TestHelper {
  private static final String MD5_OF_X = "9dd4e461268c8034f5c8564e155c67a6";

  private static final String MARKER_BODY = "INSERT INTO Marker SET hit = true; RETURN 'custom';";

  @Test
  void aFunctionNamedLikeABuiltInIsNotDefined() {
    assertThatThrownBy(() -> database.command("sql", "DEFINE FUNCTION util.md5 \"SELECT 'custom' AS result\" LANGUAGE sql"))
        .isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("util.md5")
        .hasMessageContaining("built-in");

    assertThat(database.getSchema().hasFunctionLibrary("util")).isFalse();
  }

  @Test
  void theNameOfABuiltInIsRefusedInAnyLetterCase() {
    assertThatThrownBy(() -> database.command("sql", "DEFINE FUNCTION TEXT.INDEXOF \"SELECT 'custom' AS result\" LANGUAGE sql"))
        .isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("built-in");

    assertThat(database.getSchema().hasFunctionLibrary("TEXT")).isFalse();
  }

  @Test
  void theNamesOfTheSqlFunctionsAndOfTheProceduresAreRefused() {
    // a SQL function with a dotted name, the explicit "sql." spelling of a SQL function, and a registered procedure
    for (final String name : new String[] { "vector.magnitude", "sql.abs", "db.labels" }) {
      final int dot = name.lastIndexOf('.');
      final String library = name.substring(0, dot);
      final String function = name.substring(dot + 1);
      assertThatThrownBy(() -> database.command("sql",
          "DEFINE FUNCTION `" + library + "`.`" + function + "` \"SELECT 'custom' AS result\" LANGUAGE sql"))
          .as(name).isInstanceOf(CommandSQLParsingException.class);
    }
  }

  @Test
  void builtInNamesAreToldApartFromOtherNames() {
    assertThat(FunctionLibraryFactory.isBuiltInName("util", "md5")).isTrue();
    assertThat(FunctionLibraryFactory.isBuiltInName("UTIL", "MD5")).isTrue();
    assertThat(FunctionLibraryFactory.isBuiltInName("apoc", "text.indexOf")).isTrue();
    assertThat(FunctionLibraryFactory.isBuiltInName("vector", "magnitude")).isTrue();
    assertThat(FunctionLibraryFactory.isBuiltInName("SQL", "abs")).isTrue();

    assertThat(FunctionLibraryFactory.isBuiltInName("util", "shout")).isFalse();
    assertThat(FunctionLibraryFactory.isBuiltInName("sql", "shout")).isFalse();
    assertThat(FunctionLibraryFactory.isBuiltInName("acme", "md5")).isFalse();
  }

  @Test
  void aFunctionAddedToAnExistingLibraryAlsoNeedsAnotherName() {
    database.command("sql", "DEFINE FUNCTION util.helper \"SELECT 'helper' AS result\" LANGUAGE sql");

    assertThatThrownBy(() -> database.command("sql", "DEFINE FUNCTION util.md5 \"SELECT 'custom' AS result\" LANGUAGE sql"))
        .isInstanceOf(CommandSQLParsingException.class);

    assertThat(database.getSchema().getFunctionLibrary("util").hasFunction("md5")).isFalse();
    assertThat(database.getSchema().getFunctionLibrary("util").hasFunction("helper")).isTrue();
  }

  @Test
  void theSchemaRefusesABuiltInNameOnADirectCall() {
    final FunctionDefinition function = FunctionLibraryFactory.createFunction(database, "sql", "md5", "SELECT 'custom' AS result",
        new String[0]);
    final FunctionLibraryDefinition<?> newLibrary = FunctionLibraryFactory.createLibrary(database, "util", "sql");

    assertThatThrownBy(() -> ((LocalSchema) database.getSchema()).defineFunction("util", newLibrary, function))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("util.md5");
    assertThat(database.getSchema().hasFunctionLibrary("util")).isFalse();

    final SQLFunctionLibraryDefinition library = new SQLFunctionLibraryDefinition(database, "text");
    library.registerFunction(
        (SQLFunctionDefinition) FunctionLibraryFactory.createFunction(database, "sql", "indexOf", "SELECT 1 AS result", new String[0]));
    assertThatThrownBy(() -> database.getSchema().registerFunctionLibrary(library)).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("text.indexOf");
    assertThat(database.getSchema().hasFunctionLibrary("text")).isFalse();
  }

  @Test
  void aFunctionWithAnOrdinaryNameIsStillDefinedAndCalled() {
    database.command("sql", "DEFINE FUNCTION util.shout \"SELECT :s + '!' AS result\" PARAMETERS [s] LANGUAGE sql");

    try (final ResultSet rs = database.command("sql", "SELECT `util.shout`('hey') AS r")) {
      assertThat(rs.next().<String>getProperty("r")).isEqualTo("hey!");
    }
    try (final ResultSet rs = database.command("opencypher", "CALL util.shout('hey') YIELD value RETURN value")) {
      assertThat(rs.next().<String>getProperty("value")).isEqualTo("hey!");
    }
  }

  @Test
  void aBuiltInIsCalledBeforeAFunctionOfTheLibraryWithTheSameName() {
    database.getSchema().createDocumentType("Marker");
    registerDirectly("util", "md5", MARKER_BODY, "x");
    registerDirectly("text", "indexOf", MARKER_BODY, "a", "b");

    // in a transaction, so that a body that runs is free to write its marker
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "SELECT util.md5('x') AS r, text.indexOf('abc', 'c') AS i")) {
        final Result row = rs.next();
        assertThat(row.<String>getProperty("r")).isEqualTo(MD5_OF_X);
        assertThat(row.<Number>getProperty("i").intValue()).isEqualTo(2);
      }
    });

    assertThat(markers()).isZero();
  }

  @Test
  void aCypherCallRunsTheSqlFunctionBeforeAFunctionOfTheLibraryWithTheSameName() {
    database.getSchema().createDocumentType("Marker");
    registerDirectly("vector", "magnitude", MARKER_BODY, "v");

    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", "CALL vector.magnitude([3, 4]) YIELD value RETURN value")) {
        assertThat(rs.next().<Number>getProperty("value").doubleValue()).isEqualTo(5.0);
      }
    });

    assertThat(markers()).isZero();
  }

  /** A library of native Java code is the application's own: it registers as it always did, and a call by a built-in name runs the built-in */
  public static class JavaHashes {
    public static String md5(final String value) {
      return "java";
    }
  }

  @Test
  void aLibraryOfJavaCodeStillRegistersAndTheBuiltInAnswersItsName() throws Exception {
    database.getSchema().registerFunctionLibrary(new JavaClassFunctionLibraryDefinition("util", JavaHashes.class));

    assertThat(database.getSchema().getFunctionLibrary("util").hasFunction("md5")).isTrue();
    try (final ResultSet rs = database.command("sql", "SELECT util.md5('x') AS r")) {
      assertThat(rs.next().<String>getProperty("r")).isEqualTo(MD5_OF_X);
    }
  }

  @Test
  void aSchemaHoldingABuiltInNameStillLoadsWithoutThatFunction() {
    final JSONObject root = new JSONObject().put("functions", new JSONObject().put("util", new JSONObject().put("language", "sql")
        .put("functions", new JSONObject()
            .put("md5", functionJSON("SELECT 'custom' AS result"))
            .put("helper", functionJSON("SELECT 'helper' AS result")))));

    for (final LocalSchema.SchemaMemberSource source : LocalSchema.SchemaMemberSource.values()) {
      final int failures = database.getSchema().getEmbedded().restoreSchemaMembersFromJSON(root, source);

      // an import reports the function it skipped, the schema file of the database itself loads as it is
      assertThat(failures).as(source.name()).isEqualTo(source == LocalSchema.SchemaMemberSource.IMPORTED_FILE ? 1 : 0);

      assertThat(database.getSchema().hasFunctionLibrary("util")).as(source.name()).isTrue();
      assertThat(database.getSchema().getFunctionLibrary("util").hasFunction("helper")).as(source.name()).isTrue();
      assertThat(database.getSchema().getFunctionLibrary("util").hasFunction("md5")).as(source.name()).isFalse();

      try (final ResultSet rs = database.command("sql", "SELECT util.md5('x') AS r")) {
        assertThat(rs.next().<String>getProperty("r")).as(source.name()).isEqualTo(MD5_OF_X);
      }
    }
  }

  @Test
  void aFunctionSkippedOnLoadIsNotWrittenBackWhenTheSchemaIsSaved() throws Exception {
    final JSONObject root = new JSONObject().put("functions", new JSONObject().put("util", new JSONObject().put("language", "sql")
        .put("functions", new JSONObject()
            .put("md5", functionJSON("SELECT 'custom' AS result"))
            .put("helper", functionJSON("SELECT 'helper' AS result")))));

    final LocalSchema schema = database.getSchema().getEmbedded();
    schema.restoreSchemaMembersFromJSON(root, LocalSchema.SchemaMemberSource.SCHEMA_FILE);
    schema.saveConfiguration();

    final JSONObject saved = new JSONObject(
        Files.readString(Path.of(database.getDatabasePath(), LocalSchema.SCHEMA_FILE_NAME)));
    final JSONObject savedFunctions = saved.getJSONObject("functions").getJSONObject("util").getJSONObject("functions");
    assertThat(savedFunctions.has("helper")).isTrue();
    assertThat(savedFunctions.has("md5")).isFalse();
  }

  @Test
  void aCypherCallWithTheSqlPrefixRunsTheSqlFunctionBeforeAFunctionOfTheLibraryNamedSql() {
    database.getSchema().createDocumentType("Marker");
    registerDirectly("sql", "abs", MARKER_BODY, "v");

    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", "CALL sql.abs(-3) YIELD value RETURN value")) {
        assertThat(rs.next().<Number>getProperty("value").intValue()).isEqualTo(3);
      }
    });

    assertThat(markers()).isZero();
  }

  /** A function put in the library of the schema as a program does it, past the checks of a definition */
  private void registerDirectly(final String libraryName, final String functionName, final String body, final String... parameters) {
    final SQLFunctionLibraryDefinition library = new SQLFunctionLibraryDefinition(database, libraryName);
    database.getSchema().registerFunctionLibrary(library);
    library.registerFunction(new SQLFunctionDefinition(database, functionName, body, parameters));
  }

  private long markers() {
    // count(@rid) walks the records: count(*) answers a cached counter, not the ground truth this asserts
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM Marker")) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private static JSONObject functionJSON(final String code) {
    return new JSONObject().put("code", code).put("parameters", new JSONArray());
  }
}
