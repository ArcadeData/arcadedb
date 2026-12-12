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
package com.arcadedb.query.sql;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.QueryNotIdempotentException;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.query.sql.parser.LetItem;
import com.arcadedb.query.sql.parser.LetStatement;
import com.arcadedb.query.sql.parser.Statement;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14045: a SQL script's {@code LET} assigns more than one variable - {@code LET $a = 1, $b = 2} - but only the first
 * assignment was kept: the second variable stayed undefined and every read of it answered null.
 */
class Issue14045MultiItemLetTest extends TestHelper {

  @BeforeEach
  void createSchema() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE PROPERTY T.n INTEGER");
  }

  @Test
  void everyVariableOfTheLetIsAssigned() {
    assertThat(valueOf("LET $a = 1, $b = 2; SELECT $b AS v;")).isEqualTo(2);
    assertThat(valueOf("LET $a = 1, $b = 2; SELECT $a AS v;")).isEqualTo(1);
    assertThat(valueOf("LET $a = 1, $b = 2; SELECT $a + $b AS v;")).isEqualTo(3);
  }

  @Test
  void threeVariablesAreAssigned() {
    assertThat(valueOf("LET $a = 1, $b = 2, $c = 3; SELECT $c AS v;")).isEqualTo(3);
    assertThat(valueOf("LET $a = 1, $b = 2, $c = 3; SELECT $a + $b + $c AS v;")).isEqualTo(6);
  }

  @Test
  void theLaterVariablesCanBeUsedByTheFollowingStatements() {
    database.transaction(() -> database.command("sqlscript", "LET $a = 1, $b = 2; INSERT INTO T SET n = $b;"));
    try (final ResultSet rs = database.query("sql", "SELECT n FROM T")) {
      assertThat(rs.next().<Integer>getProperty("n")).isEqualTo(2);
    }
    assertThat(valueOf("LET $a = 1, $b = $a + 1; SELECT $b AS v;")).isEqualTo(2);
  }

  @Test
  void aSingleVariableLetStillWorks() {
    assertThat(valueOf("LET $a = 1; SELECT $a AS v;")).isEqualTo(1);
  }

  @Test
  void aLaterItemCanBeAStatement() {
    database.transaction(() -> database.command("sql", "INSERT INTO T SET n = 42"));

    // parenthesized or bare, the later item answers what the same assignment answers in a LET of its own
    final Object alone = valueOf("LET $b = (SELECT n FROM T); SELECT $b.n AS v;");
    assertThat(alone).isEqualTo(List.of(42));
    assertThat(valueOf("LET $a = 1, $b = (SELECT n FROM T); SELECT $b.n AS v;")).isEqualTo(alone);
    assertThat(valueOf("LET $a = 1, $b = SELECT n FROM T; SELECT $b.n AS v;")).isEqualTo(alone);
    assertThat(valueOf("LET $a = 1, $b = (SELECT n FROM T), $c = 3; SELECT $a + $c AS v;")).isEqualTo(4);
  }

  @Test
  void aLaterItemThatWritesIsStillAWrite() {
    final String script = "LET $a = 1, $b = (INSERT INTO T SET n = 7);";

    // the read-only gate reaches the later items: the script is no query
    assertThat(database.getQueryEngine("sqlscript").analyze(script).isIdempotent()).isFalse();
    assertThatThrownBy(() -> database.query("sqlscript", script)).isInstanceOf(QueryNotIdempotentException.class);
    assertThat(countOfT()).isZero();

    database.transaction(() -> database.command("sqlscript", script));
    assertThat(countOfT()).isEqualTo(1);
  }

  @Test
  void theLetPrintsAndCopiesEveryItem() {
    final SQLAntlrParser parser = new SQLAntlrParser(database);
    for (final String text : new String[] { "LET $a = 1, $b = 2", "LET $a = 1, $b = 2, $c = $a + $b", "LET $a = 1, $b = (SELECT n FROM T)",
        "LET $a = (SELECT n FROM T), $b = 2" }) {
      final LetStatement let = (LetStatement) parser.parseScript(text).getFirst();
      assertThat(let.toString()).isEqualTo(text);

      final LetStatement copy = let.copy();
      assertThat(copy).isNotSameAs(let).isEqualTo(let).hasSameHashCodeAs(let);
      assertThat(copy.additionalItems).hasSameSizeAs(let.additionalItems);
      assertThat(copy.toString()).isEqualTo(text);

      // what it prints parses back into the same statement
      assertThat(parser.parseScript(let.toString()).getFirst()).isEqualTo(let);
    }

    final Statement two = parser.parseScript("LET $a = 1, $b = 2").getFirst();
    assertThat(two).isNotEqualTo(parser.parseScript("LET $a = 1").getFirst());
    assertThat(two).isNotEqualTo(parser.parseScript("LET $a = 1, $b = 3").getFirst());
    assertThat(((LetStatement) two).getVariableNames()).containsExactly("$a", "$b");
  }

  @Test
  void aStatementThatOtherItemsFollowIsPrintedInParentheses() {
    // bare, the comma after the statement would read as part of it when the text is parsed again
    final SQLAntlrParser parser = new SQLAntlrParser(database);
    final LetStatement alone = new LetStatement();
    alone.variableName = new Identifier("$a");
    alone.statement = parser.parse("SELECT n FROM T");
    assertThat(alone.toString()).isEqualTo("LET $a = SELECT n FROM T");

    final LetStatement followed = alone.copy();
    final LetItem item = new LetItem();
    item.setVarName(new Identifier("$b"));
    item.setExpression(parser.parseExpression("2"));
    followed.additionalItems.add(item);
    assertThat(followed.toString()).isEqualTo("LET $a = (SELECT n FROM T), $b = 2");
    assertThat(((LetStatement) parser.parseScript(followed.toString()).getFirst()).getVariableNames()).containsExactly("$a", "$b");
  }

  private long countOfT() {
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM T")) {
      return rs.next().<Long>getProperty("c");
    }
  }

  private Object valueOf(final String script) {
    try (final ResultSet rs = database.query("sqlscript", script)) {
      final Result row = rs.next();
      return row.getProperty("v");
    }
  }
}
