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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.StallAwareStopwatch;

;

/**
 * Tests for WHERE clause with logical operators, NULL checks, and regex matching.
 * Tests AND, OR, NOT operators, IS NULL/IS NOT NULL, and regex (=~) operator.
 */
public class OpenCypherWhereClauseTest {
  private Database database;

  @BeforeEach
  void setUp() {
    database = new DatabaseFactory("./target/databases/testopencypherWhere").create();
    database.getSchema().createVertexType("Person");

    // Create test data
    database.transaction(() -> {
      database.command("opencypher", "CREATE (p:Person {name: 'Alice', age: 30, email: 'alice@example.com'})");
      database.command("opencypher", "CREATE (p:Person {name: 'Bob', age: 25, email: 'bob@test.com'})");
      database.command("opencypher", "CREATE (p:Person {name: 'Charlie', age: 35})"); // No email
      database.command("opencypher", "CREATE (p:Person {name: 'David', age: 40, email: 'david@example.com'})");
      database.command("opencypher", "CREATE (p:Person {name: 'Eve', age: 28})"); // No email
    });
  }

  @AfterEach
  void tearDown() {
    if (database != null) {
      database.drop();
      database = null;
    }
  }

  @Test
  void whereWithAND() {
    // Test AND operator: age > 25 AND age < 35
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE p.age > 25 AND p.age < 35 RETURN p.name ORDER BY p.name");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Alice");
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Eve");
    assertThat(result.hasNext()).isFalse();
  }

  @Test
  void whereWithOR() {
    // Test OR operator: age < 26 OR age > 35
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE p.age < 26 OR p.age > 35 RETURN p.name ORDER BY p.name");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Bob");
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("David");
    assertThat(result.hasNext()).isFalse();
  }

  @Test
  void whereWithNOT() {
    // Test NOT operator: NOT(age > 30)
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE NOT p.age > 30 RETURN p.name ORDER BY p.name");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Alice");
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Bob");
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Eve");
    assertThat(result.hasNext()).isFalse();
  }

  @Test
  void whereWithComplexLogic() {
    // Test combined AND with NOT: age > 35 AND NOT name = 'David'
    // Note: Parenthesized OR expressions need additional parser work
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE p.age > 35 AND NOT p.name = 'David' RETURN p.name ORDER BY p.name");

    assertThat(result.hasNext()).isFalse(); // No one matches: only David has age > 35
  }

  @Test
  void whereISNULL() {
    // Test IS NULL: email IS NULL
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE p.email IS NULL RETURN p.name ORDER BY p.name");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Charlie");
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Eve");
    assertThat(result.hasNext()).isFalse();
  }

  @Test
  void whereISNOTNULL() {
    // Test IS NOT NULL: email IS NOT NULL
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE p.email IS NOT NULL RETURN p.name ORDER BY p.name");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Alice");
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Bob");
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("David");
    assertThat(result.hasNext()).isFalse();
  }

  @Test
  void whereWithRegex() {
    // Test regex matching: name =~ 'Alice'
    // Start with exact match first
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE p.name =~ 'Alice' RETURN p.name ORDER BY p.name");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Alice");
    assertThat(result.hasNext()).isFalse();
  }

  @Test
  void whereWithRegexPattern() {
    // Test regex with pattern: name =~ 'A.*'
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE p.name =~ 'A.*' RETURN p.name ORDER BY p.name");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Alice");
    assertThat(result.hasNext()).isFalse();
  }

  @Test
  void whereWithRegexAndLogic() {
    // Test regex with AND: name =~ 'A.*' AND age = 30
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE p.name =~ 'A.*' AND p.age = 30 RETURN p.name ORDER BY p.name");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Alice");
    assertThat(result.hasNext()).isFalse();
  }

  // Issue #5282: `=~` must return null (not false) when either operand is null (three-valued logic).
  @Test
  void regexReturnsNullWhenPatternIsNull() {
    final ResultSet rs = database.query("opencypher", "RETURN \"hello\" =~ null AS result");
    assertThat(rs.hasNext()).isTrue();
    final Result row = rs.next();
    assertThat(row.<Object>getProperty("result")).isNull();
    assertThat(rs.hasNext()).isFalse();
  }

  @Test
  void regexReturnsNullWhenValueIsNull() {
    final ResultSet rs = database.query("opencypher", "RETURN null =~ \".*\" AS result");
    assertThat(rs.hasNext()).isTrue();
    final Result row = rs.next();
    assertThat(row.<Object>getProperty("result")).isNull();
    assertThat(rs.hasNext()).isFalse();
  }

  @Test
  void regexReturnsNullWhenBothOperandsAreNull() {
    final ResultSet rs = database.query("opencypher", "RETURN null =~ null AS result");
    assertThat(rs.hasNext()).isTrue();
    final Result row = rs.next();
    assertThat(row.<Object>getProperty("result")).isNull();
    assertThat(rs.hasNext()).isFalse();
  }

  @Test
  void regexStillMatchesWhenBothOperandsNonNull() {
    final ResultSet rs = database.query("opencypher", "RETURN \"hello\" =~ \"h.*o\" AS result");
    assertThat(rs.hasNext()).isTrue();
    final Result row = rs.next();
    assertThat(row.<Boolean>getProperty("result")).isTrue();
    assertThat(rs.hasNext()).isFalse();
  }

  @Test
  void patternThatBacktracksWithoutReadingIsAbortedByRegexTimeout() {
    // Issue #12595: anchors and zero-width alternation backtrack 2^n times without one charAt(), the only call the regex
    // deadline hears of, so the query kept its thread busy for as long as the backtracking took
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_REGEX_TIMEOUT, 200L);

    // 11 groups are 2,048 ways, the smallest fixture past the limit: if the refusal regressed the query would return at once and
    // the test fail, where the issue's n = 40 would hang the JVM
    final String regex = "\\A" + "(?:\\A|\\A)".repeat(11) + "\\z";

    final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
    assertThatThrownBy(() -> database.query("opencypher", "RETURN $input =~ $regex AS result", Map.of("input", "ab", "regex", regex)).next())
        .isInstanceOf(TimeoutException.class).hasMessageContaining("without reading");

    stopwatch.assertGaveUpWithin(5000, "the configured 200ms deadline from a backtrack that reads nothing");
  }

  @Test
  void catastrophicPatternIsAbortedByRegexTimeout() {
    // Issue #5886: (.*a){20}$ against "a".repeat(40) + "!" triggers catastrophic backtracking in
    // java.util.regex. Matcher.matches() never polls interrupts or a deadline while backtracking, so
    // arcadedb.command.timeout cannot stop it; only arcadedb.command.regexTimeout, enforced inside the
    // match itself, can.
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_REGEX_TIMEOUT, 200L);

    final String pathologicalInput = "a".repeat(40) + "!";

    final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
    assertThatThrownBy(() -> database.query("opencypher", "RETURN $input =~ '(.*a){20}$' AS result",
        Map.of("input", pathologicalInput)).next())
        .isInstanceOf(TimeoutException.class);

    // Generous upper bound: proves the query was aborted near the configured deadline rather than
    // merely being slow (the unbounded match takes tens of seconds).
    stopwatch.assertGaveUpWithin(5000, "the configured 200ms deadline from an unbounded match");
  }

  @Test
  void regexSharesOneTimeoutBudgetAcrossAllRowsInTheScan() {
    // Issue #5886, 6th review pass: a WHERE ... =~ clause scanning many rows must not let each row's own
    // evaluation start a fresh regexTimeout budget - otherwise a graph shaped so every matched node triggers
    // catastrophic backtracking could still cost up to node count * regexTimeout overall. The deadline is
    // cached on the per-execution CommandContext (the same mechanism MatchesCondition uses on the SQL side),
    // computed once for the lifetime of the query execution across the whole scan - not as an instance field
    // on the RegexExpression AST node itself, which a later review pass (regexDeadlineDoesNotLeakAcrossCached
    // QueryExecutions below) found would go stale across repeated executions of a cached query.
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_REGEX_TIMEOUT, 200L);

    final String pathological = "a".repeat(40) + "!";
    database.transaction(() -> {
      for (int i = 0; i < 10; i++)
        database.command("opencypher", "CREATE (p:PerRowPathological {name: $name})", Map.of("name", pathological));
    });

    final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
    assertThatThrownBy(
        () -> database.query("opencypher", "MATCH (p:PerRowPathological) WHERE p.name =~ '(.*a){20}$' RETURN p.name").next())
        .isInstanceOf(TimeoutException.class);

    // 10 independent 200ms-per-row budgets would take >= 2000ms; a query-wide shared deadline keeps the whole
    // scan close to the single configured 200ms bound instead.
    stopwatch.assertStayedUnder(1000, "one query-wide deadline, not one 200ms budget per row");
  }

  @Test
  void regexDeadlineDoesNotLeakAcrossCachedQueryExecutions() {
    // Issue #5886, 8th review pass (CRITICAL, caught before merge): RegexExpression instances are parsed once
    // and reused across every execution of that same query text via CypherStatementCache (keyed by normalized
    // query string, confirmed by RegexExpression having no copy() unlike SQL's MatchesCondition.copy()).
    // Caching the deadline as an instance field (mirroring compiledPattern's existing instance-field caching)
    // is correct for compiledPattern - content-addressed, never goes stale - but wrong for a deadline, which is
    // a point in time: once it lapses, every LATER execution of that same cached query would throw a spurious
    // TimeoutException on a completely benign, non-catastrophic match. Fixed by caching on the per-execution
    // CommandContext instead (see regexSharesOneTimeoutBudgetAcrossAllRowsInTheScan above).
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_REGEX_TIMEOUT, 300L);

    // Long enough that matching needs >= 256 charAt() calls (TimeBoundRegex's deadline-check interval), so a
    // stale cached deadline would actually be observed rather than the match finishing before the first check.
    database.transaction(() -> database.command("opencypher", "CREATE (n:RegexCacheReuse {name: $n})", Map.of("n", "b".repeat(300))));

    final String query = "MATCH (n:RegexCacheReuse) WHERE n.name =~ 'b+' RETURN n.name";

    // First execution: parses (and caches) the query; before the fix, this also cached a since-expired deadline
    // as an instance field on the shared RegexExpression AST node.
    assertThat(database.query("opencypher", query).hasNext()).isTrue();

    try {
      Thread.sleep(400); // let the first execution's deadline lapse
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }

    // Second execution of the exact same query text reuses the cached AST (the same RegexExpression instance)
    // but must get its own fresh deadline - not throw TimeoutException on this ordinary, non-catastrophic match
    // just because the first execution's deadline already lapsed.
    assertThat(database.query("opencypher", query).hasNext()).isTrue();
  }

  // Issue #5282: NOT (null =~ ...) must stay null, not become true.
  @Test
  void regexNullPropagatesThroughNot() {
    final ResultSet rs = database.query("opencypher", "RETURN NOT (\"hello\" =~ null) AS result");
    assertThat(rs.hasNext()).isTrue();
    final Result row = rs.next();
    assertThat(row.<Object>getProperty("result")).isNull();
    assertThat(rs.hasNext()).isFalse();
  }

  // Issue #13838: a non-string operand is not matched as its text, the match is unknown (null) as for STARTS WITH / ENDS WITH /
  // CONTAINS, so a regex does not select rows over a number or a boolean column that Neo4j does not select.
  @Test
  void regexOverANonStringOperandIsNull() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (:RegexProbe {id: 1, num: 42, flt: 4.5, flag: true, txt: 'abc'})"));

    final ResultSet rs = database.query("opencypher", "MATCH (n:RegexProbe) RETURN n.num =~ '4.*' AS num, n.flt =~ '4.*' AS flt, "
        + "n.flag =~ 't.*' AS flag, n.txt =~ 'a.*' AS match, n.txt =~ 'z.*' AS miss, n.num STARTS WITH '4' AS sibling");
    assertThat(rs.hasNext()).isTrue();
    final Result row = rs.next();
    assertThat(row.<Object>getProperty("num")).isNull();
    assertThat(row.<Object>getProperty("flt")).isNull();
    assertThat(row.<Object>getProperty("flag")).isNull();
    // the control: a stored String is matched as before
    assertThat(row.<Boolean>getProperty("match")).isTrue();
    assertThat(row.<Boolean>getProperty("miss")).isFalse();
    assertThat(row.<Object>getProperty("sibling")).isNull();
    assertThat(rs.hasNext()).isFalse();
  }

  @Test
  void regexOverANonStringOperandExcludesTheRowInWhere() {
    database.transaction(() -> database.command("opencypher", "CREATE (:RegexProbe {id: 1, num: 42, txt: 'abc'})"));

    assertThat(database.query("opencypher", "MATCH (n:RegexProbe) WHERE n.num =~ '4.*' RETURN count(n) AS c").next()
        .<Long>getProperty("c")).isEqualTo(0L);
    assertThat(database.query("opencypher", "MATCH (n:RegexProbe) WHERE n.txt =~ 'a.*' RETURN count(n) AS c").next()
        .<Long>getProperty("c")).isEqualTo(1L);
    // NOT of an unknown stays unknown: the row is still excluded
    assertThat(database.query("opencypher", "MATCH (n:RegexProbe) WHERE NOT (n.num =~ '4.*') RETURN count(n) AS c").next()
        .<Long>getProperty("c")).isEqualTo(0L);
  }

  @Test
  void regexOverANonStringLiteralOrParameterIsNull() {
    assertThat(database.query("opencypher", "RETURN 42 =~ '4.*' AS v").next().<Object>getProperty("v")).isNull();
    assertThat(database.query("opencypher", "RETURN true =~ 't.*' AS v").next().<Object>getProperty("v")).isNull();
    assertThat(database.query("opencypher", "RETURN [1, 2] =~ '.*' AS v").next().<Object>getProperty("v")).isNull();
    assertThat(database.query("opencypher", "RETURN $value =~ '4.*' AS v", Map.of("value", 42)).next().<Object>getProperty("v"))
        .isNull();
    // a non-string pattern is unknown too, as StringMatchExpression answers it
    assertThat(database.query("opencypher", "RETURN 'abc' =~ 42 AS v").next().<Object>getProperty("v")).isNull();
  }

  // Issue #5282: a WHERE predicate that is null on a row must exclude it (same as false in filtering).
  @Test
  void regexNullPatternExcludesRowsInWhere() {
    final ResultSet rs = database.query("opencypher",
        "MATCH (p:Person) WHERE p.name =~ null RETURN p.name");
    assertThat(rs.hasNext()).isFalse();
  }

  @Test
  void whereWithIN() {
    // Test IN operator: name IN ['Alice', 'Bob']
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE p.name IN ['Alice', 'Bob'] RETURN p.name ORDER BY p.name");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Alice");
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Bob");
    assertThat(result.hasNext()).isFalse();
  }

  @Test
  void whereWithINNumbers() {
    // Test IN operator with numbers: age IN [25, 30, 35]
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE p.age IN [25, 30, 35] RETURN p.name ORDER BY p.name");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Alice");
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Bob");
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Charlie");
    assertThat(result.hasNext()).isFalse();
  }

  @Test
  void whereWithINAndLogic() {
    // Test IN with AND: name IN ['Alice', 'Bob', 'Charlie'] AND age > 28
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE p.name IN ['Alice', 'Bob', 'Charlie'] AND p.age > 28 RETURN p.name ORDER BY p.name");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Alice");
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Charlie");
    assertThat(result.hasNext()).isFalse();
  }

  @Test
  void whereWithNullCheckAndComparison() {
    // Test IS NOT NULL with comparison: email IS NOT NULL AND age >= 30
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE p.email IS NOT NULL AND p.age >= 30 RETURN p.name ORDER BY p.name");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Alice");
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("David");
    assertThat(result.hasNext()).isFalse();
  }

  @Test
  void whereAllComparisonOperators() {
    // Test all comparison operators
    ResultSet result;

    // Equals
    result = database.query("opencypher", "MATCH (p:Person) WHERE p.age = 30 RETURN p.name");
    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Alice");
    assertThat(result.hasNext()).isFalse();

    // Not equals
    result = database.query("opencypher", "MATCH (p:Person) WHERE p.age != 30 RETURN count(p) as cnt");
    assertThat(result.next().<Long>getProperty("cnt")).isEqualTo(4L);

    // Less than
    result = database.query("opencypher", "MATCH (p:Person) WHERE p.age < 30 RETURN count(p) as cnt");
    assertThat(result.next().<Long>getProperty("cnt")).isEqualTo(2L);

    // Greater than
    result = database.query("opencypher", "MATCH (p:Person) WHERE p.age > 30 RETURN count(p) as cnt");
    assertThat(result.next().<Long>getProperty("cnt")).isEqualTo(2L);

    // Less than or equal
    result = database.query("opencypher", "MATCH (p:Person) WHERE p.age <= 30 RETURN count(p) as cnt");
    assertThat(result.next().<Long>getProperty("cnt")).isEqualTo(3L);

    // Greater than or equal
    result = database.query("opencypher", "MATCH (p:Person) WHERE p.age >= 30 RETURN count(p) as cnt");
    assertThat(result.next().<Long>getProperty("cnt")).isEqualTo(3L);
  }

  @Test
  void whereComplexConditions() {
    // Test multiple AND conditions: age > 25 AND age < 35 AND email IS NOT NULL
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE p.age > 25 AND p.age < 35 AND p.email IS NOT NULL RETURN p.name ORDER BY p.name");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Alice");
    assertThat(result.hasNext()).isFalse();
  }

  @Test
  void whereStartsWith() {
    // Test STARTS WITH operator
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE p.name STARTS WITH 'A' RETURN p.name ORDER BY p.name");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Alice");
    assertThat(result.hasNext()).isFalse();
  }

  @Test
  void whereEndsWith() {
    // Test ENDS WITH operator
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE p.name ENDS WITH 'e' RETURN p.name ORDER BY p.name");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Alice");
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Charlie");
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Eve");
    assertThat(result.hasNext()).isFalse();
  }

  @Test
  void whereContains() {
    // Test CONTAINS operator
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE p.name CONTAINS 'li' RETURN p.name ORDER BY p.name");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Alice");
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Charlie");
    assertThat(result.hasNext()).isFalse();
  }

  @Test
  void whereStartsWithEmailDomain() {
    // Test STARTS WITH on email property
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE p.email STARTS WITH 'alice' RETURN p.name");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Alice");
    assertThat(result.hasNext()).isFalse();
  }

  @Test
  void whereEndsWithEmailDomain() {
    // Test ENDS WITH on email domain
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE p.email ENDS WITH '@example.com' RETURN p.name ORDER BY p.name");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Alice");
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("David");
    assertThat(result.hasNext()).isFalse();
  }

  @Test
  void whereStringMatchWithAND() {
    // Test string matching combined with AND
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE p.name STARTS WITH 'A' AND p.age > 28 RETURN p.name");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Alice");
    assertThat(result.hasNext()).isFalse();
  }

  @Test
  void whereParenthesizedOR() {
    // Test parenthesized OR with AND (operator precedence)
    // (age < 26 OR age > 35) AND email IS NOT NULL
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE (p.age < 26 OR p.age > 35) AND p.email IS NOT NULL RETURN p.name ORDER BY p.name");

    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Bob");
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("David");
    assertThat(result.hasNext()).isFalse();
  }

  @Test
  void whereComplexParenthesizedExpressions() {
    // Test nested parentheses with multiple OR and AND
    // ((age < 28 OR age > 35) AND email IS NOT NULL) OR (name CONTAINS 'li' AND age = 35)
    final ResultSet result = database.query("opencypher",
        "MATCH (p:Person) WHERE ((p.age < 28 OR p.age > 35) AND p.email IS NOT NULL) OR (p.name CONTAINS 'li' AND p.age = 35) RETURN p.name ORDER BY p.name");

    // Should match:
    // - Bob (age 25 < 28, has email)
    // - David (age 40 > 35, has email)
    // - Charlie (name contains 'li', age 35, but no email - still matches)
    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Bob");
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("Charlie");
    assertThat(result.next().<String>getProperty("p.name")).isEqualTo("David");
    assertThat(result.hasNext()).isFalse();
  }

  /** See issue #3128 */
  @Nested
  class IdFunctionInWhereRegression {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/issue-3128-basic").create();
      database.getSchema().createVertexType("Node");
      database.getSchema().createEdgeType("in");
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    @Test
    void idFunctionInWhereClause() {
      database.transaction(() -> {
        database.command("opencypher", "CREATE (a:Node {name: 'Node1'})");
        database.command("opencypher", "CREATE (b:Node {name: 'Node2'})");
      });

      ResultSet result = database.query("opencypher", "MATCH (n:Node) WHERE n.name = 'Node1' RETURN ID(n) AS id");
      Number node1Id = (Number) result.next().getProperty("id");

      result = database.query("opencypher", "MATCH (n:Node) WHERE n.name = 'Node2' RETURN ID(n) AS id");
      Number node2Id = (Number) result.next().getProperty("id");

      result = database.query("opencypher",
          "MATCH (a) WHERE ID(a) = $sourceId RETURN a",
          Map.of("sourceId", node1Id));

      int count = 0;
      while (result.hasNext()) {
        Result r = result.next();
        Vertex v = (Vertex) r.toElement();
        count++;
      }

      assertThat(count).isEqualTo(1);

      result = database.query("opencypher",
          "MATCH (b) WHERE ID(b) = $targetId RETURN b",
          Map.of("targetId", node2Id));

      count = 0;
      while (result.hasNext()) {
        Result r = result.next();
        Vertex v = (Vertex) r.toElement();
        count++;
      }

      assertThat(count).isEqualTo(1);
    }

    @Test
    void idFunctionWithMultipleMatches() {
      database.transaction(() -> {
        database.command("opencypher", "CREATE (a:Node {name: 'Source'})");
        database.command("opencypher", "CREATE (b:Node {name: 'Target'})");
      });

      ResultSet result = database.query("opencypher", "MATCH (n:Node) WHERE n.name = 'Source' RETURN ID(n) AS id");
      Number sourceId = (Number) result.next().getProperty("id");

      result = database.query("opencypher", "MATCH (n:Node) WHERE n.name = 'Target' RETURN ID(n) AS id");
      Number targetId = (Number) result.next().getProperty("id");

      result = database.query("opencypher",
          """
          MATCH (a) WHERE ID(a) = $sourceId \
          MATCH (b) WHERE ID(b) = $targetId \
          RETURN a, b""",
          Map.of("sourceId", sourceId, "targetId", targetId));

      assertThat(result.hasNext()).isTrue();
      Result r = result.next();
      Vertex a = (Vertex) r.getProperty("a");
      Vertex b = (Vertex) r.getProperty("b");

      assertThat(a.get("name")).isEqualTo("Source");
      assertThat(b.get("name")).isEqualTo("Target");
    }
  }

  /** See issue #3132 */
  @Nested
  class IdFunctionWithInOperatorRegression {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/issue-3132").create();
      database.getSchema().createVertexType("CHUNK");

      database.transaction(() -> {
        for (int i = 0; i < 5; i++) {
          database.command("opencypher", "CREATE (n:CHUNK {text: 'Chunk " + i + "'})");
        }
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    @Test
    void idFunctionInReturnClause() {
      ResultSet result = database.query("opencypher", "MATCH (n:CHUNK) RETURN ID(n) AS id, n.text AS text");

      int count = 0;
      while (result.hasNext()) {
        Result r = result.next();
        Number id = (Number) r.getProperty("id");
        String text = (String) r.getProperty("text");
        assertThat(id).isNotNull();
        assertThat(text).isNotNull();
        count++;
      }

      assertThat(count).isEqualTo(5);
    }

    @Test
    void idFunctionInWhereClauseWithInOperator() {
      ResultSet result = database.query("opencypher", "MATCH (n:CHUNK) RETURN ID(n) AS id");
      List<Number> allIds = new ArrayList<>();
      while (result.hasNext()) {
        Number id = (Number) result.next().getProperty("id");
        allIds.add(id);
      }

      assertThat(allIds).hasSize(5);

      List<Number> queryIds = List.of(allIds.get(0), allIds.get(2), allIds.get(4));

      result = database.query("opencypher",
          "MATCH (n:CHUNK) WHERE ID(n) IN $ids RETURN n.text as text, ID(n) as id",
          Map.of("ids", queryIds));

      List<Number> returnedIds = new ArrayList<>();
      List<String> texts = new ArrayList<>();
      while (result.hasNext()) {
        Result r = result.next();
        Number id = (Number) r.getProperty("id");
        String text = (String) r.getProperty("text");
        returnedIds.add(id);
        texts.add(text);
      }

      assertThat(returnedIds).hasSize(3);
      assertThat(returnedIds).containsExactlyInAnyOrderElementsOf(queryIds);
      assertThat(texts).containsExactlyInAnyOrder("Chunk 0", "Chunk 2", "Chunk 4");
    }

    @Test
    void idFunctionWithAllIds() {
      ResultSet result = database.query("opencypher", "MATCH (n:CHUNK) RETURN ID(n) AS id");
      List<Number> allIds = new ArrayList<>();
      while (result.hasNext()) {
        Number id = (Number) result.next().getProperty("id");
        allIds.add(id);
      }

      List<Number> queryIds = List.of(allIds.get(2), allIds.get(1), allIds.get(0), allIds.get(4), allIds.get(3));

      result = database.query("opencypher",
          "MATCH (n:CHUNK) WHERE ID(n) IN $ids RETURN n.text as text, ID(n) as id",
          Map.of("ids", queryIds));

      List<Number> returnedIds = new ArrayList<>();
      while (result.hasNext()) {
        Result r = result.next();
        Number id = (Number) r.getProperty("id");
        returnedIds.add(id);
      }

      assertThat(returnedIds).hasSize(5);
      assertThat(returnedIds).containsExactlyInAnyOrderElementsOf(allIds);
    }

    @Test
    void idFunctionWithTwoIds() {
      ResultSet result = database.query("opencypher", "MATCH (n:CHUNK) RETURN ID(n) AS id ORDER BY id");
      List<Number> allIds = new ArrayList<>();
      while (result.hasNext()) {
        Number id = (Number) result.next().getProperty("id");
        allIds.add(id);
      }

      List<Number> queryIds = List.of(allIds.get(1), allIds.get(3));

      result = database.query("opencypher",
          "MATCH (n:CHUNK) WHERE ID(n) IN $ids RETURN n.text as text, ID(n) as id",
          Map.of("ids", queryIds));

      List<Number> returnedIds = new ArrayList<>();
      while (result.hasNext()) {
        Result r = result.next();
        Number id = (Number) r.getProperty("id");
        returnedIds.add(id);
      }

      assertThat(returnedIds).hasSize(2);
      assertThat(returnedIds).containsExactlyInAnyOrderElementsOf(queryIds);
    }
  }

  /** See issue #3320 */
  @Nested
  class EmptyWhereClauseRegression {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/testissue3320").create();
      database.getSchema().createVertexType("Person");
      database.transaction(() -> {
        database.command("opencypher", "CREATE (p:Person {name: 'Alice', age: 30})");
        database.command("opencypher", "CREATE (p:Person {name: 'Bob', age: 25})");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    @Test
    void emptyWhereClauseShouldError() {
      assertThatThrownBy(() -> database.query("opencypher", "MATCH (n) WHERE RETURN n"))
          .isInstanceOf(CommandParsingException.class);
    }

    @Test
    void emptyWhereClauseWithTypeShouldError() {
      assertThatThrownBy(() -> database.query("opencypher", "MATCH (n:Person) WHERE RETURN n"))
          .isInstanceOf(CommandParsingException.class);
    }

    @Test
    void validWhereClauseShouldStillWork() {
      final ResultSet result = database.query("opencypher", "MATCH (n:Person) WHERE n.age > 26 RETURN n.name");
      final List<Result> results = new ArrayList<>();
      while (result.hasNext())
        results.add(result.next());

      assertThat(results).hasSize(1);
      assertThat(results.get(0).<String>getProperty("n.name")).isEqualTo("Alice");
    }

    @Test
    void matchWithoutWhereShouldWork() {
      final ResultSet result = database.query("opencypher", "MATCH (n:Person) RETURN n.name ORDER BY n.name");
      final List<Result> results = new ArrayList<>();
      while (result.hasNext())
        results.add(result.next());

      assertThat(results).hasSize(2);
      assertThat(results.get(0).<String>getProperty("n.name")).isEqualTo("Alice");
      assertThat(results.get(1).<String>getProperty("n.name")).isEqualTo("Bob");
    }
  }

  /** See issue #3336 */
  @Nested
  class TernaryNullLogicRegression {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/test-issue3336").create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    @Test
    void ternaryAndWithNull() {
      try (final ResultSet rs = database.query("opencypher",
          "RETURN (true AND null) AS r1, (false AND null) AS r2")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat(row.<Object>getProperty("r1")).isNull();
        assertThat(row.<Boolean>getProperty("r2")).isEqualTo(false);
      }
    }

    @Test
    void ternaryOrWithNull() {
      try (final ResultSet rs = database.query("opencypher",
          "RETURN (true OR null) AS r3, (false OR null) AS r4")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat(row.<Boolean>getProperty("r3")).isEqualTo(true);
        assertThat(row.<Object>getProperty("r4")).isNull();
      }
    }

    @Test
    void ternaryNotNull() {
      try (final ResultSet rs = database.query("opencypher",
          "RETURN (NOT null) AS r5")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat(row.<Object>getProperty("r5")).isNull();
      }
    }

    @Test
    void ternaryNullAndNull() {
      try (final ResultSet rs = database.query("opencypher",
          "RETURN (null AND null) AS r6, (null OR null) AS r7")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat(row.<Object>getProperty("r6")).isNull();
        assertThat(row.<Object>getProperty("r7")).isNull();
      }
    }

    @Test
    void originalIssueQuery() {
      try (final ResultSet rs = database.query("opencypher",
          "RETURN (true AND null) AS r1, (false AND null) AS r2, (true OR null) AS r3, (NOT null) AS r4")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat(row.<Object>getProperty("r1")).isNull();
        assertThat(row.<Boolean>getProperty("r2")).isEqualTo(false);
        assertThat(row.<Boolean>getProperty("r3")).isEqualTo(true);
        assertThat(row.<Object>getProperty("r4")).isNull();
      }
    }

    @Test
    void nonNullLogicStillWorks() {
      try (final ResultSet rs = database.query("opencypher",
          "RETURN (true AND true) AS r1, (true AND false) AS r2, (true OR false) AS r3, (NOT true) AS r4, (NOT false) AS r5")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat(row.<Boolean>getProperty("r1")).isTrue();
        assertThat(row.<Boolean>getProperty("r2")).isFalse();
        assertThat(row.<Boolean>getProperty("r3")).isTrue();
        assertThat(row.<Boolean>getProperty("r4")).isFalse();
        assertThat(row.<Boolean>getProperty("r5")).isTrue();
      }
    }
  }

  /** See issue #3403 */
  @Nested
  class NotOperatorParenthesesRegression {
    private Database database;
    private static final String DB_PATH = "./target/databases/test-issue3403";

    @BeforeEach
    void setUp() {
      new File(DB_PATH).mkdirs();
      database = new DatabaseFactory(DB_PATH).create();

      database.getSchema().createVertexType("DOCUMENT");
      database.getSchema().createVertexType("CHUNK");
      database.getSchema().createVertexType("IMAGE");
      database.getSchema().createEdgeType("in");

      database.transaction(() -> {
        database.command("opencypher", "CREATE (d:DOCUMENT {id: 1})");
        database.command("opencypher", "CREATE (d:DOCUMENT {id: 2})");
        database.command("opencypher", "CREATE (d:DOCUMENT {id: 3})");
        database.command("opencypher", "CREATE (d:DOCUMENT {id: 4})");
        database.command("opencypher", "CREATE (d:DOCUMENT {id: 5})");

        for (int i = 1; i <= 25; i++) {
          database.command("opencypher", "CREATE (c:CHUNK {id: " + i + "})");
        }

        database.command("opencypher", "CREATE (i:IMAGE {id: 1})");
        database.command("opencypher", "CREATE (i:IMAGE {id: 2})");
        database.command("opencypher", "CREATE (i:IMAGE {id: 3})");

        for (int docId = 1; docId <= 5; docId++) {
          for (int chunkOffset = 0; chunkOffset < 5; chunkOffset++) {
            int chunkId = (docId - 1) * 5 + chunkOffset + 1;
            database.command("opencypher",
                "MATCH (d:DOCUMENT {id: " + docId + "}), (c:CHUNK {id: " + chunkId + "}) " +
                "CREATE (c)-[:in]->(d)");
          }
        }

        for (int chunkId = 1; chunkId <= 17; chunkId++) {
          int imageId = ((chunkId - 1) % 3) + 1;
          database.command("opencypher",
              "MATCH (c:CHUNK {id: " + chunkId + "}), (i:IMAGE {id: " + imageId + "}) " +
              "CREATE (c)-[:connected_to]->(i)");
        }
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    @Test
    void notOperatorWithoutParentheses() {
      final String query1 = """
                            MATCH (nodeDOc:DOCUMENT)<-[rel:in]-(chunk:CHUNK) \
                            WHERE NOT (chunk:CHUNK)--(:IMAGE) \
                            RETURN nodeDOc, chunk""";

      long count1;
      try (final ResultSet rs = database.query("opencypher", query1)) {
        count1 = rs.stream().count();
      }

      assertThat(count1).isGreaterThan(0);
    }

    @Test
    void notOperatorWithParentheses() {
      final String query2 = """
                            MATCH (nodeDOc:DOCUMENT)<-[rel:in]-(chunk:CHUNK) \
                            WHERE (NOT (chunk:CHUNK)--(:IMAGE)) \
                            RETURN nodeDOc, chunk""";

      long count2;
      try (final ResultSet rs = database.query("opencypher", query2)) {
        count2 = rs.stream().count();
      }

      assertThat(count2).isGreaterThan(0);
    }

    @Test
    void bothQueriesReturnSameResults() {
      final String query1 = """
                            MATCH (nodeDOc:DOCUMENT)<-[rel:in]-(chunk:CHUNK) \
                            WHERE NOT (chunk:CHUNK)--(:IMAGE) \
                            RETURN nodeDOc, chunk""";

      final String query2 = """
                            MATCH (nodeDOc:DOCUMENT)<-[rel:in]-(chunk:CHUNK) \
                            WHERE (NOT (chunk:CHUNK)--(:IMAGE)) \
                            RETURN nodeDOc, chunk""";

      long count1;
      try (final ResultSet rs = database.query("opencypher", query1)) {
        count1 = rs.stream().count();
      }

      long count2;
      try (final ResultSet rs = database.query("opencypher", query2)) {
        count2 = rs.stream().count();
      }

      assertThat(count1).isEqualTo(count2)
          .withFailMessage("Expected both queries to return the same number of results, but got " +
                          count1 + " vs " + count2);
    }

    @Test
    void simpleNotPattern() {
      final String query1 = "MATCH (c:CHUNK) WHERE NOT (c)--(:IMAGE) RETURN c";
      final String query2 = "MATCH (c:CHUNK) WHERE (NOT (c)--(:IMAGE)) RETURN c";

      long count1;
      try (final ResultSet rs = database.query("opencypher", query1)) {
        count1 = rs.stream().count();
      }

      long count2;
      try (final ResultSet rs = database.query("opencypher", query2)) {
        count2 = rs.stream().count();
      }

      assertThat(count1).isEqualTo(count2)
          .withFailMessage("Simple NOT pattern: Expected both queries to return the same number of results");
    }

    @Test
    void tripleParentheses() {
      final String query1 = "MATCH (c:CHUNK) WHERE NOT (c)--(:IMAGE) RETURN c";
      final String query2 = "MATCH (c:CHUNK) WHERE (((NOT (c)--(:IMAGE)))) RETURN c";

      long count1;
      try (final ResultSet rs = database.query("opencypher", query1)) {
        count1 = rs.stream().count();
      }

      long count2;
      try (final ResultSet rs = database.query("opencypher", query2)) {
        count2 = rs.stream().count();
      }

      assertThat(count1).isEqualTo(count2)
          .withFailMessage("Triple parentheses: Expected both queries to return the same number of results");
    }

    @Test
    void multipleParenthesesAroundPattern() {
      final String query1 = "MATCH (c:CHUNK) WHERE NOT (c)--(:IMAGE) RETURN c";
      final String query2 = "MATCH (c:CHUNK) WHERE NOT (((c)--(:IMAGE))) RETURN c";

      long count1;
      try (final ResultSet rs = database.query("opencypher", query1)) {
        count1 = rs.stream().count();
      }

      long count2;
      try (final ResultSet rs = database.query("opencypher", query2)) {
        count2 = rs.stream().count();
      }

      assertThat(count1).isEqualTo(count2)
          .withFailMessage("Multiple parentheses around pattern: Expected both queries to return the same number of results");
    }

    @Test
    void complexOriginalQueryWithTripleParentheses() {
      final String query1 = """
                            MATCH (nodeDOc:DOCUMENT)<-[rel:in]-(chunk:CHUNK) \
                            WHERE NOT (chunk:CHUNK)--(:IMAGE) \
                            RETURN nodeDOc, chunk""";

      final String query2 = """
                            MATCH (nodeDOc:DOCUMENT)<-[rel:in]-(chunk:CHUNK) \
                            WHERE (((NOT (chunk:CHUNK)--(:IMAGE)))) \
                            RETURN nodeDOc, chunk""";

      long count1;
      try (final ResultSet rs = database.query("opencypher", query1)) {
        count1 = rs.stream().count();
      }

      long count2;
      try (final ResultSet rs = database.query("opencypher", query2)) {
        count2 = rs.stream().count();
      }

      assertThat(count1).isEqualTo(count2)
          .withFailMessage("Complex query with triple parentheses: Expected both queries to return the same number of results");
    }
  }

  @Nested
  class ListPredicateFilterPushdownTest {

    @BeforeEach
    void preparePersonNodes() {
      // Clean up first in case previous test left data, then create fresh
      database.command("opencypher", "MATCH (n:Person) DETACH DELETE n");
      database.command("opencypher",
          "CREATE (:Person {name:'Alice'}), (:Person {name:'Bob'}), (:Person {name:'Charlie'})");
    }

    @Test
    void anyPredicateInWhere() {
      final ResultSet rs = database.query("opencypher",
          "MATCH (p:Person) WHERE any(x IN ['Alice'] WHERE x = p.name) RETURN p.name AS name ORDER BY name");
      final List<String> names = new ArrayList<>();
      while (rs.hasNext())
        names.add(rs.next().getProperty("name"));
      assertThat(names).containsExactly("Alice");
    }

    @Test
    void notAnyPredicateInWhere() {
      final ResultSet rs = database.query("opencypher",
          "MATCH (p:Person) WHERE NOT any(x IN ['Alice'] WHERE x = p.name) RETURN p.name AS name ORDER BY name");
      final List<String> names = new ArrayList<>();
      while (rs.hasNext())
        names.add(rs.next().getProperty("name"));
      assertThat(names).containsExactly("Bob", "Charlie");
    }

    @Test
    void allPredicateInWhere() {
      final ResultSet rs = database.query("opencypher",
          "MATCH (p:Person) WHERE all(x IN ['Alice', 'Bob'] WHERE x <> p.name) RETURN p.name AS name ORDER BY name");
      final List<String> names = new ArrayList<>();
      while (rs.hasNext())
        names.add(rs.next().getProperty("name"));
      assertThat(names).containsExactly("Charlie");
    }

    @Test
    void nonePredicateInWhere() {
      final ResultSet rs = database.query("opencypher",
          "MATCH (p:Person) WHERE none(x IN ['Alice'] WHERE x = p.name) RETURN p.name AS name ORDER BY name");
      final List<String> names = new ArrayList<>();
      while (rs.hasNext())
        names.add(rs.next().getProperty("name"));
      assertThat(names).containsExactly("Bob", "Charlie");
    }

    @Test
    void singlePredicateInWhere() {
      final ResultSet rs = database.query("opencypher",
          "MATCH (p:Person) WHERE single(x IN ['Alice'] WHERE x = p.name) RETURN p.name AS name ORDER BY name");
      final List<String> names = new ArrayList<>();
      while (rs.hasNext())
        names.add(rs.next().getProperty("name"));
      assertThat(names).containsExactly("Alice");
    }
  }

  /** See issue #4108 */
  @Nested
  class WhereRelLabelRegression {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/issue-4108-where-rel-label").create();
      database.transaction(() -> {
        database.command("opencypher", "CREATE (n1:Person {name:'Alice'}), (n2:Person {name:'Bob'}), (n3:Person {name:'Charlie'})");
        database.command("opencypher",
            "MATCH (n1:Person {name:'Alice'}), (n2:Person {name:'Bob'}) CREATE (n1)-[:KNOWS]->(n2)");
        database.command("opencypher",
            "MATCH (n2:Person {name:'Bob'}), (n3:Person {name:'Charlie'}) CREATE (n2)-[:KNOWS]->(n3)");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Issue #4108: WHERE r:Label on a bound relationship variable matches by relationship type
    @Test
    void whereRelTypeOnBoundRelMatchesAll() {
      final ResultSet rs = database.query("opencypher", "MATCH (a)-[b]->(c) WHERE b:KNOWS RETURN count(b) AS cnt");
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().<Number>getProperty("cnt").longValue()).isEqualTo(2L);
    }

    // Issue #4108: WHERE r:Label rejects rows when the bound relationship type does not match
    @Test
    void whereRelTypeMismatchOnBoundRelReturnsZero() {
      final ResultSet rs = database.query("opencypher", "MATCH (a)-[b]->(c) WHERE b:NONEXISTENT RETURN count(b) AS cnt");
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().<Number>getProperty("cnt").longValue()).isEqualTo(0L);
    }

    // Issue #4108: WHERE r:A|B union matches relationships of any listed type
    @Test
    void whereRelTypeUnionOnBoundRelMatchesAny() {
      final ResultSet rs = database.query("opencypher",
          "MATCH (a)-[b]->(c) WHERE b:KNOWS|LIKES RETURN count(b) AS cnt");
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().<Number>getProperty("cnt").longValue()).isEqualTo(2L);
    }

    // Issue #4108: NOT r:Label inverts the bound-relationship type test correctly
    @Test
    void whereNotRelTypeOnBoundRelMatchesNone() {
      final ResultSet rs = database.query("opencypher", "MATCH (a)-[b]->(c) WHERE NOT b:KNOWS RETURN count(b) AS cnt");
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().<Number>getProperty("cnt").longValue()).isEqualTo(0L);
    }
  }

  /** See issue #4110 */
  @Nested
  class WhereBarePatternRegression {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/issue-4110-where-bare-pattern").create();
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Person {name:'Alice'}), (:Person {name:'Bob'})");
        database.command("opencypher",
            "MATCH (a:Person {name:'Alice'}), (b:Person {name:'Bob'}) CREATE (a)-[:KNOWS]->(b)");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Issue #4110: bare uncorrelated pattern predicate in WHERE is true for all outer rows when any relationship exists
    @Test
    void barePatternPredicateMatchesAllWhenRelationshipExists() {
      final ResultSet rs = database.query("opencypher",
          "MATCH (p:Person) WHERE ()-[]->() RETURN p.name AS name ORDER BY name");
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().<String>getProperty("name")).isEqualTo("Alice");
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().<String>getProperty("name")).isEqualTo("Bob");
      assertThat(rs.hasNext()).isFalse();
    }

    // Issue #4110: NOT bare-pattern existence predicate rejects all rows when relationships exist
    @Test
    void notBarePatternPredicateRejectsAllWhenRelationshipExists() {
      final ResultSet rs = database.query("opencypher",
          "MATCH (p:Person) WHERE NOT ()-[]->() RETURN p.name AS name ORDER BY name");
      assertThat(rs.hasNext()).isFalse();
    }

    // Issue #4110: bare-pattern existence predicate yields false for all rows when no relationship exists
    @Test
    void barePatternPredicateRejectsAllWhenNoRelationshipExists() {
      database.transaction(() -> database.command("opencypher", "MATCH ()-[r:KNOWS]->() DELETE r"));
      final ResultSet rs = database.query("opencypher",
          "MATCH (p:Person) WHERE ()-[]->() RETURN p.name AS name");
      assertThat(rs.hasNext()).isFalse();
    }

    // Issue #4110: bare-pattern existence predicate honors relationship type filters
    @Test
    void barePatternPredicateMatchesByRelationshipType() {
      final ResultSet rs = database.query("opencypher",
          "MATCH (p:Person) WHERE ()-[:KNOWS]->() RETURN p.name AS name ORDER BY name");
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().<String>getProperty("name")).isEqualTo("Alice");
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().<String>getProperty("name")).isEqualTo("Bob");
      assertThat(rs.hasNext()).isFalse();
    }

    // Issue #4110: bare-pattern existence predicate with a missing relationship type yields no rows
    @Test
    void barePatternPredicateRejectsByMissingRelationshipType() {
      final ResultSet rs = database.query("opencypher",
          "MATCH (p:Person) WHERE ()-[:NONEXISTENT]->() RETURN p.name AS name");
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /** See issue #4112 */
  @Nested
  class WhereFalseRegression {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/issue-4112-where-false").create();
      database.transaction(() -> database.command("opencypher", "CREATE (:Person {name:'Alice'})"));
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Issue #4112: WHERE false rejects all rows
    @Test
    void whereFalseReturnsZeroRows() {
      final ResultSet rs = database.query("opencypher", "MATCH (p:Person) WHERE false RETURN p.name AS name");
      assertThat(rs.hasNext()).isFalse();
    }

    // Issue #4112: WHERE true returns all rows unchanged
    @Test
    void whereTrueReturnsAllRows() {
      final ResultSet rs = database.query("opencypher", "MATCH (p:Person) WHERE true RETURN p.name AS name");
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().<String>getProperty("name")).isEqualTo("Alice");
      assertThat(rs.hasNext()).isFalse();
    }

    // Issue #4112: short-circuit AND with literal false rejects all rows
    @Test
    void whereFalseAndPredicateReturnsZeroRows() {
      final ResultSet rs = database.query("opencypher", "MATCH (p:Person) WHERE false AND p.name = 'Alice' RETURN p.name AS name");
      assertThat(rs.hasNext()).isFalse();
    }

    // Issue #4112: predicate AND literal false rejects all rows
    @Test
    void wherePredicateAndFalseReturnsZeroRows() {
      final ResultSet rs = database.query("opencypher", "MATCH (p:Person) WHERE p.name = 'Alice' AND false RETURN p.name AS name");
      assertThat(rs.hasNext()).isFalse();
    }

    // Issue #4112: false OR predicate returns only rows matching the predicate
    @Test
    void whereFalseOrPredicateReturnsMatchingRows() {
      final ResultSet rs = database.query("opencypher", "MATCH (p:Person) WHERE false OR p.name = 'Alice' RETURN p.name AS name");
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().<String>getProperty("name")).isEqualTo("Alice");
      assertThat(rs.hasNext()).isFalse();
    }

    // Issue #4112: boolean comparison true = false yields false and rejects all rows
    @Test
    void whereTrueEqualsFalseReturnsZeroRows() {
      final ResultSet rs = database.query("opencypher", "MATCH (p:Person) WHERE true = false RETURN p.name AS name");
      assertThat(rs.hasNext()).isFalse();
    }

    // Issue #4112: NOT true is false and rejects all rows
    @Test
    void whereNotTrueReturnsZeroRows() {
      final ResultSet rs = database.query("opencypher", "MATCH (p:Person) WHERE NOT true RETURN p.name AS name");
      assertThat(rs.hasNext()).isFalse();
    }

    // Issue #4112: NOT false is true and returns all rows
    @Test
    void whereNotFalseReturnsAllRows() {
      final ResultSet rs = database.query("opencypher", "MATCH (p:Person) WHERE NOT false RETURN p.name AS name");
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().<String>getProperty("name")).isEqualTo("Alice");
      assertThat(rs.hasNext()).isFalse();
    }
  }
}
