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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.function.cypher.CypherFunctionDefinition;
import com.arcadedb.function.cypher.CypherFunctionLibraryDefinition;
import com.arcadedb.function.polyglot.JavascriptFunctionDefinition;
import com.arcadedb.function.polyglot.JavascriptFunctionLibraryDefinition;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.function.sql.SQLFunctionDefinition;
import com.arcadedb.function.sql.SQLFunctionLibraryDefinition;
import com.arcadedb.query.opencypher.procedures.CypherProcedureRegistry;
import com.arcadedb.query.sql.SQLScriptQueryEngine;

import java.util.Locale;

/**
 * Central factory that maps a language identifier ("js", "sql", "opencypher"/"cypher") to the concrete
 * {@link FunctionLibraryDefinition} / {@link FunctionDefinition} implementation. It is shared by the {@code DEFINE
 * FUNCTION} statement and by the schema loader that restores persisted function libraries after a restart (issue #5121),
 * so the language-to-class mapping lives in a single place.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class FunctionLibraryFactory {
  /** The library name that spells a SQL function in a Cypher call: {@code sql.abs} */
  private static final String SQL_NAMESPACE = "sql";

  private FunctionLibraryFactory() {
  }

  /**
   * Returns the canonical name of a function language, the one {@link FunctionLibraryDefinition#getLanguage()} reports
   * ({@code cypher} is an alias of {@code opencypher}), or {@code null} if the language is not supported.
   */
  public static String canonicalLanguage(final String language) {
    if (language == null)
      return null;
    // CASE-INSENSITIVE, AS EVERY OTHER KEYWORD OF THE STATEMENT: "LANGUAGE JS" USED TO BE REPORTED AS NOT SUPPORTED
    final String lower = language.toLowerCase(Locale.ENGLISH);
    return switch (lower) {
      case "js", "sql", "opencypher" -> lower;
      case "cypher" -> "opencypher";
      default -> null;
    };
  }

  /**
   * Refuses to add a function written in {@code language} to an existing library written in another one (issue
   * #8423). A library executes, persists and restores every function it holds as its own language, so a mismatch can
   * never work: it used to surface as a raw {@link ClassCastException} from the library instead of a message naming
   * both languages. A library with no language is one registered programmatically (e.g. a Java class library), which
   * {@code DEFINE FUNCTION} cannot add to either.
   *
   * @throws IllegalArgumentException if the library does not accept functions written in {@code language}
   */
  public static void checkLibraryLanguage(final FunctionLibraryDefinition library, final String language) {
    final String libraryLanguage = library.getLanguage();
    if (libraryLanguage == null)
      throw new IllegalArgumentException(
          "Cannot define a function in library '" + library.getName() + "': it is not a user-defined function library");

    final String canonical = languageOrFail(language);
    if (!libraryLanguage.equals(canonical))
      throw new IllegalArgumentException(
          "Cannot define a '" + language + "' function in library '" + library.getName() + "': it is a '" + libraryLanguage
              + "' library, and a library holds functions of one language only");
  }

  /**
   * Whether {@code libraryName.functionName} (any letter case) is a name the engine answers itself: a SQL function, a stateless
   * function of the unified registry or of the Cypher one (with or without its {@code apoc.} prefix), a registered Cypher
   * procedure, or the {@code sql.} spelling of a SQL function. A call by such a name runs the built-in, so a user-defined
   * function under it can never be the one that is called.
   */
  public static boolean isBuiltInName(final String libraryName, final String functionName) {
    final String name = libraryName + "." + functionName;
    final DefaultSQLFunctionFactory sqlFunctions = DefaultSQLFunctionFactory.getInstance();
    return sqlFunctions.hasNamespacedFunction(name) || CypherFunctionRegistry.hasFunction(name)
        || CypherProcedureRegistry.hasProcedure(name)
        || (SQL_NAMESPACE.equalsIgnoreCase(libraryName) && sqlFunctions.hasFunction(functionName));
  }

  /**
   * Refuses the definition of a function whose name {@link #isBuiltInName} answers true for.
   *
   * @throws IllegalArgumentException if {@code libraryName.functionName} is the name of a built-in function
   */
  public static void checkNotBuiltInName(final String libraryName, final String functionName) {
    if (isBuiltInName(libraryName, functionName))
      throw new IllegalArgumentException(
          "Cannot define function '" + libraryName + "." + functionName + "': the name is already used by a built-in function");
  }

  /**
   * The canonical language of a user-defined function, as {@link #createFunction} builds it, or {@code null} for any
   * other kind of function (e.g. a Java method registered programmatically).
   */
  public static String languageOf(final FunctionDefinition function) {
    return switch (function) {
      case JavascriptFunctionDefinition ignored -> "js";
      case SQLFunctionDefinition ignored -> "sql";
      case CypherFunctionDefinition ignored -> "opencypher";
      case null, default -> null;
    };
  }

  /**
   * Refuses an SQL or a Cypher function whose body does not parse, where it is defined (issue #14692): accepted, it failed every
   * call, and only there. The body is parsed by the parser of the engine that runs it, which is what every call does first: what
   * it refuses here is what it refuses at each call. For Cypher that includes the checks its parser makes on the text alone (a
   * variable that is not defined). Nothing is resolved against the schema, so a body may name a type or call a function that is
   * defined after it. A JavaScript body is compiled by its library when it is registered.
   * <p>
   * Asked by {@code LocalSchema.defineFunction} only, never when a schema is loaded: a function stored before the check existed
   * still loads, and still fails when it is called.
   *
   * @throws CommandParsingException when the body does not parse
   */
  public static void checkBodyParses(final DatabaseInternal database, final String libraryName, final FunctionDefinition function) {
    switch (function) {
      case SQLFunctionDefinition sql when sql.getImplementation() != null -> {
        try {
          SQLScriptQueryEngine.parseScript(sql.getImplementation(), database);
        } catch (final CommandSQLParsingException e) {
          throw new CommandSQLParsingException(
              "SQL function '" + libraryName + "." + function.getName() + "' does not parse: " + e.getMessage(), e,
              sql.getImplementation());
        }
      }
      case CypherFunctionDefinition cypher when cypher.getImplementation() != null -> {
        try {
          database.getQueryEngine("opencypher").analyze(cypher.getImplementation());
        } catch (final CommandParsingException e) {
          throw new CommandParsingException(
              "Cypher function '" + libraryName + "." + function.getName() + "' does not parse: " + parseErrorOf(e), e);
        }
      }
      case null, default -> {
      }
    }
  }

  /** The message of the parser, which the Cypher engine reports as the cause of its own "Error analyzing" one. */
  private static String parseErrorOf(final CommandParsingException e) {
    final Throwable cause = e.getCause();
    return cause != null && cause.getMessage() != null ? cause.getMessage() : e.getMessage();
  }

  private static String languageOrFail(final String language) {
    final String canonical = canonicalLanguage(language);
    if (canonical == null)
      throw new IllegalArgumentException("Error on function creation: language '" + language + "' not supported");
    return canonical;
  }

  public static FunctionLibraryDefinition createLibrary(final Database database, final String libraryName, final String language) {
    return switch (languageOrFail(language)) {
      case "js" -> new JavascriptFunctionLibraryDefinition(database, libraryName);
      case "sql" -> new SQLFunctionLibraryDefinition(database, libraryName);
      case "opencypher" -> new CypherFunctionLibraryDefinition(database, libraryName);
      default -> throw new IllegalStateException("Unreachable language '" + language + "'");
    };
  }

  public static FunctionDefinition createFunction(final Database database, final String language, final String functionName,
      final String code, final String[] parameters) {
    return switch (languageOrFail(language)) {
      case "js" -> new JavascriptFunctionDefinition(functionName, code, parameters);
      case "sql" -> new SQLFunctionDefinition(database, functionName, code, parameters);
      case "opencypher" -> new CypherFunctionDefinition(database, functionName, code, parameters);
      default -> throw new IllegalStateException("Unreachable language '" + language + "'");
    };
  }
}
