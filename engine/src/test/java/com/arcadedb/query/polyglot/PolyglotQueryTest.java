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
package com.arcadedb.query.polyglot;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.CommandScriptException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityUser;
import org.graalvm.polyglot.PolyglotException;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

class PolyglotQueryTest extends TestHelper {
  @Test
  void sum() {
    final ResultSet result = database.command("js", "3 + 5");
    assertThat(result.hasNext()).isTrue();
    assertThat((Integer) result.next().getProperty("value")).isEqualTo(8);
  }

  @Test
  void databaseQuery() {
    database.transaction(() -> {
      database.getSchema().createVertexType("Product");
      database.newVertex("Product").set("name", "Amiga 1200", "price", 900).save();
    });

    final ResultSet result = database.command("js", "database.query('sql', 'select from Product')");
    assertThat(result.hasNext()).isTrue();

    final Vertex vertex = result.next().getRecord().get().asVertex();
    assertThat(vertex.get("name")).isEqualTo("Amiga 1200");
    assertThat(vertex.get("price")).isEqualTo(900);
  }

  /** Issue #14073: what the guest itself raised is the caller's script failing, on every protocol. */
  @Test
  void aFailureTheScriptRaisedIsTheCallersMistake() {
    for (final String script : List.of("x = = 1", "nosuchfunction()", "throw new Error('boom')"))
      assertThatThrownBy(() -> database.command("js", script)).as(script).isInstanceOf(CommandScriptException.class)
          .hasCauseInstanceOf(PolyglotException.class)
          .satisfies(e -> assertThat(ErrorCategory.of(e)).as(script).isEqualTo(ErrorCategory.VALIDATION));
  }

  /**
   * Issue #14073: a failure of what the script CALLED is not a mistake in the script. GraalVM does not chain the host
   * exception under the polyglot one, so the engine has to carry it, or no protocol can tell a duplicated key from a typo.
   */
  @Test
  void aFailureOfWhatTheScriptCalledKeepsItsOwnCategory() {
    database.transaction(() -> {
      database.getSchema().createDocumentType("ScriptUnique").createProperty("id", Integer.class);
      database.getSchema().getType("ScriptUnique").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
      database.newDocument("ScriptUnique").set("id", 1).save();
    });

    assertThatThrownBy(() -> database.command("js",
        "database.begin(); database.command('sql', 'INSERT INTO ScriptUnique SET id = 1'); database.commit();"))
        .isInstanceOf(CommandExecutionException.class).isNotInstanceOf(CommandScriptException.class)
        .hasRootCauseInstanceOf(DuplicatedKeyException.class)
        .satisfies(e -> assertThat(ErrorCategory.of(e)).isEqualTo(ErrorCategory.DUPLICATED_KEY))
        .satisfies(e -> assertThat(e.getSuppressed()).as("the guest stack rides along").hasSize(1)
            .allSatisfy(s -> assertThat(s).isInstanceOf(PolyglotException.class)));

    assertThatThrownBy(() -> database.command("js", "database.command('sql', 'SELEKT 1')"))
        .isInstanceOf(CommandExecutionException.class).isNotInstanceOf(CommandScriptException.class)
        .hasCauseInstanceOf(CommandSQLParsingException.class)
        .satisfies(e -> assertThat(ErrorCategory.of(e)).isEqualTo(ErrorCategory.PARSING));
  }

  @Test
  void sandbox() {
    // BY DEFAULT NO JAVA PACKAGES ARE ACCESSIBLE
    try {
      final ResultSet result = database.command("js", "let BigDecimal = Java.type('java.math.BigDecimal'); new BigDecimal(1)");
      assertThat(result.hasNext()).isFalse();
      fail("It should not execute the function");
    } catch (final Exception e) {
      assertThat(e instanceof CommandExecutionException).isTrue();
      assertThat(e.getCause() instanceof PolyglotException).isTrue();
      assertThat(e.getCause().getMessage().contains("java.math.BigDecimal")).isTrue();
    }

    // ALLOW ACCESSING TO BIG DECIMAL CLASS
    ((LocalDatabase) database).registerReusableQueryEngine(
        new PolyglotQueryEngine.PolyglotQueryEngineFactory("js").setAllowedPackages(List.of("java.math.BigDecimal"))
            .getInstance((DatabaseInternal) database));

    final ResultSet result = database.command("js", "let BigDecimal = Java.type('java.math.BigDecimal'); new BigDecimal(1)");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<BigDecimal>getProperty("value")).isEqualTo(new BigDecimal(1));
  }

  @Test
  void sandboxSystem() {
    // BY DEFAULT NO JAVA PACKAGES ARE ACCESSIBLE
    try {
      final ResultSet result = database.command("js", "let System = Java.type('java.lang.System'); System.exit(1)");
      assertThat(result.hasNext()).isFalse();
      fail("It should not execute the function");
    } catch (final Exception e) {
      assertThat(e instanceof CommandExecutionException).isTrue();
      assertThat(e.getCause() instanceof PolyglotException).isTrue();
      assertThat(e.getCause().getMessage().contains("java.lang.System")).isTrue();
    }
  }

  @Test
  void sandboxClassLoaderEscape() {
    // GHSA-48qw-824m-86pr: a script must not be able to walk from a bound Java object (database) to an arbitrary
    // class through its class loader, bypassing the allowedPackages whitelist (here java.io.File is never allowed).
    try {
      database.command("js",
          "var cl = database.getClass().getClassLoader(); cl.loadClass('java.io.File');");
      fail("It should not be able to reach the class loader from a bound object");
    } catch (final Exception e) {
      assertThat(e).isInstanceOf(CommandExecutionException.class);
      assertThat(e.getCause()).isInstanceOf(PolyglotException.class);
    }
  }

  @Test
  void sandboxReflectionEscape() {
    // The same whitelist bypass must be blocked when reached via Class reflection (forName / getDeclaredConstructor)
    // instead of the class loader.
    try {
      database.command("js", "database.getClass().forName('java.io.File');");
      fail("It should not be able to use Class.forName from a bound object");
    } catch (final Exception e) {
      assertThat(e).isInstanceOf(CommandExecutionException.class);
      assertThat(e.getCause()).isInstanceOf(PolyglotException.class);
    }
  }

  @Test
  void timeout() {
    GlobalConfiguration.POLYGLOT_COMMAND_TIMEOUT.setValue(2000);
    try {
      database.command("js", "while(true);");
      fail("It should go in timeout");
    } catch (final Exception e) {
      assertThat(e instanceof CommandExecutionException).isTrue();
      assertThat(e.getCause() instanceof TimeoutException).isTrue();
    } finally {
      GlobalConfiguration.POLYGLOT_COMMAND_TIMEOUT.reset();
    }
  }

  /**
   * Issue #6759: the script context is shared by every caller on the database, and parameters used to be bound to it
   * and never removed, so a value one command passed stayed readable by the next one - from any caller.
   */
  @Test
  void parametersDoNotLeakIntoTheNextCommand() {
    final ResultSet withParameter = database.command("js", "x", Map.of("x", 5));
    assertThat(withParameter.next().<Object>getProperty("value")).isEqualTo(5);

    // Same engine, same context, no parameter: 'x' must be gone rather than still resolving to 5.
    try {
      database.command("js", "x");
      fail("The parameter of the previous command is still bound");
    } catch (final CommandExecutionException e) {
      assertThat(e.getCause()).isInstanceOf(PolyglotException.class);
      assertThat(e.getCause().getMessage()).contains("x is not defined");
    }
  }

  /**
   * Issue #6759: a parameter is allowed to shadow a binding the engine owns for the duration of one command, but the
   * original must come back afterwards - removing it outright would break every later script.
   */
  @Test
  void aParameterShadowingAnEngineBindingIsRestored() {
    final ResultSet shadowed = database.command("js", "database", Map.of("database", "not-a-database"));
    assertThat(shadowed.next().<Object>getProperty("value")).isEqualTo("not-a-database");

    database.transaction(() -> database.getSchema().createVertexType("Restored"));

    // The real 'database' binding is back: this would throw if the parameter had simply been unbound.
    final ResultSet result = database.command("js", "database.query('sql', 'select from Restored')");
    assertThat(result.hasNext()).isFalse();
  }

  /**
   * Issue #6759: a timed-out script must leave the shared context usable. Before the fix the only cancellation was
   * {@code Future.cancel(true)}, i.e. a host-thread interrupt a guest loop is free to ignore.
   */
  @Test
  void theEngineStaysUsableAfterATimeout() {
    GlobalConfiguration.POLYGLOT_COMMAND_TIMEOUT.setValue(2000);
    try {
      try {
        database.command("js", "while(true);");
        fail("It should go in timeout");
      } catch (final Exception e) {
        assertThat(e).isInstanceOf(CommandExecutionException.class);
        assertThat(e.getCause()).isInstanceOf(TimeoutException.class);
      }
    } finally {
      GlobalConfiguration.POLYGLOT_COMMAND_TIMEOUT.reset();
    }

    final ResultSet result = database.command("js", "3 + 5");
    assertThat(result.hasNext()).isTrue();
    assertThat((Integer) result.next().getProperty("value")).isEqualTo(8);
  }

  @Test
  void analyzeQuery() {
    final QueryEngine.AnalyzedQuery analyzed = database.getQueryEngine("js").analyze("3 + 5");
    assertThat(analyzed.isDDL()).isFalse();
    assertThat(analyzed.isIdempotent()).isFalse();
  }


  /**
   * Regression for #8420: host code must not reach or replace the live security state through the bound database object.
   * A {@code LANGUAGE js} function runs on the caller's thread, inside the request it was called from - the path on
   * which {@code database.getContext()} is the request's own context and a replaced user outlives the script.
   */
  @Test
  void functionCannotReplaceOrReadTheCurrentUser() {
    database.command("sql", "DEFINE FUNCTION sec.dropUser 'database.getContext().setCurrentUser(null); return 1;' LANGUAGE js");
    database.command("sql", "DEFINE FUNCTION sec.readUser 'return database.getContext().getCurrentUser().getName();' LANGUAGE js");

    final DatabaseContext.DatabaseContextTL context = ((DatabaseInternal) database).getContext();
    final SecurityDatabaseUser user = proxy(SecurityDatabaseUser.class, new AtomicInteger());
    context.setCurrentUser(user);
    try {
      assertThatThrownBy(() -> {
        try (final ResultSet rs = database.query("sql", "SELECT `sec.dropUser`() AS r")) {
          rs.next();
        }
      }).as("a function must not be able to replace the user of the request it runs in").isNotNull();
      assertThat(context.getCurrentUser()).isSameAs(user);

      // WITHOUT THE SANDBOX THIS ANSWERS THE USER'S NAME: THE SCRIPT HOLDS THE LIVE USER OBJECT AND ITS MUTATORS
      assertThatThrownBy(() -> {
        try (final ResultSet rs = database.query("sql", "SELECT `sec.readUser`() AS r")) {
          rs.next();
        }
      }).as("a function must not be able to reach the user of the request it runs in").isNotNull();
    } finally {
      context.setCurrentUser(null);
    }
  }

  @Test
  void scriptCannotCallAUserMutatorWhateverPathHandsTheUserOut() {
    final AtomicInteger calls = new AtomicInteger();
    final SecurityDatabaseUser databaseUser = proxy(SecurityDatabaseUser.class, calls);
    final SecurityUser serverUser = proxy(SecurityUser.class, calls);

    assertDenied("user.getName();", Map.of("user", databaseUser));
    assertDenied("user.getName();", Map.of("user", serverUser));

    assertThat(calls.get()).as("no user method may have been invoked by the script").isZero();
  }

  @Test
  void theRestOfTheDatabaseApiIsStillReachable() {
    // POSITIVE CONTROL: ONLY THE SECURITY STATE IS WALLED OFF, NOT THE BOUND DATABASE OBJECT
    try (final ResultSet rs = database.command("js", "database.getName();")) {
      assertThat(rs.next().<String>getProperty("value")).isEqualTo(database.getName());
    }
  }

  private void assertDenied(final String script, final Map<String, Object> parameters) {
    assertThatThrownBy(() -> database.command("js", script, parameters))
        .isInstanceOf(CommandExecutionException.class)
        .hasCauseInstanceOf(PolyglotException.class);
  }

  @SuppressWarnings("unchecked")
  private static <T> T proxy(final Class<T> type, final AtomicInteger calls) {
    return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] { type }, (proxy, method, args) -> {
      // COUNTED ONLY FOR THE CALLS A SCRIPT MAKES: THE ENGINE'S OWN PERMISSION CHECKS ARE ANSWERED "ALLOWED"
      if (method.getReturnType() == boolean.class)
        return true;
      calls.incrementAndGet();
      return method.getReturnType() == String.class ? "someone" : null;
    });
  }
}
