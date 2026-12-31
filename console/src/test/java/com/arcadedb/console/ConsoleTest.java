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
package com.arcadedb.console;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Record;
import com.arcadedb.database.async.DatabaseAsyncExecutorImpl;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import com.arcadedb.server.TestServerHelper;
import com.arcadedb.utility.FileUtils;
import org.jline.reader.LineReader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.text.SimpleDateFormat;
import java.util.Arrays;
import java.util.Iterator;
import java.util.Locale;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConsoleTest {
  private static final String  DB_NAME = "console";
  private        Console console;
  private        String  absoluteDBPath;


  @BeforeAll
  static void eliminateTerminalThreads() {
    System.setProperty("org.jline.terminal.dumb", "true");
    System.setProperty("jline.terminal.type", "none");
  }

  @BeforeEach
  void populate() throws IOException {
    File dbFile = new File("./target/databases");
    absoluteDBPath = dbFile.getAbsolutePath().replace('\\', '/');
    FileUtils.deleteRecursively(dbFile);
    GlobalConfiguration.SERVER_ROOT_PATH.setValue("./target");
    console = new Console();
    assertThat(console.parse("create database " + DB_NAME + "; close")).isTrue();
  }

  @AfterEach
  void drop() throws IOException {
    console.close();
    TestServerHelper.checkActiveDatabases();
//    assertThat(console.parse("drop database " + DB_NAME + "; close", false)).isTrue();
    GlobalConfiguration.resetAll();
  }

  @Test
  @DisabledOnOs({OS.WINDOWS})
  void dropCreateWithLocalUrl() throws Exception {
    String localUrl = "local:/" + absoluteDBPath + "/" + DB_NAME;
    assertThat(console.parse("drop database " + localUrl + "; close", false)).isTrue();
    assertThat(console.parse("create database " + localUrl + "; close", false)).isTrue();
  }

  @Test
  void testNull() throws Exception {
    assertThat(console.parse(null)).isTrue();
  }

  @Test
  void empty() throws Exception {
    assertThat(console.parse("")).isTrue();
  }

  @Test
  void empty2() throws Exception {
    assertThat(console.parse(" ")).isTrue();
  }

  @Test
  void empty3() throws Exception {
    assertThat(console.parse(";")).isTrue();
  }

  @Test
  void comment() throws Exception {
    assertThat(console.parse("-- This is a comment;")).isTrue();
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/5457">...</a>: a semicolon inside a comment must not terminate the command.
   */
  @Test
  void commentWithSemicolon() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();

    final StringBuilder buffer = new StringBuilder();
    console.setOutput(buffer::append);

    assertThat(console.parse("select 11 as value  -- A comment with a semicolon ; errors here")).isTrue();
    assertThat(buffer.toString()).contains("11").doesNotContain("ERROR");

    buffer.setLength(0);
    assertThat(console.parse("select 22 as value /* a block ; comment */; select 33 as value")).isTrue();
    assertThat(buffer.toString()).contains("22").contains("33").doesNotContain("ERROR");

    buffer.setLength(0);
    assertThat(console.parse("-- a full line comment ; with a semicolon")).isTrue();
    assertThat(buffer.toString()).doesNotContain("ERROR");

    buffer.setLength(0);
    assertThat(console.parse("select 'a ; b' as value")).isTrue();
    assertThat(buffer.toString()).contains("a ; b").doesNotContain("ERROR");
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/5457">...</a>: with Cypher the line comment is `//`, while `--` is an undirected
   * relationship in a pattern.
   */
  @Test
  void cypherCommentWithSemicolon() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("create vertex type Person")).isTrue();
    assertThat(console.parse("set language = cypher")).isTrue();

    final StringBuilder buffer = new StringBuilder();
    console.setOutput(buffer::append);

    assertThat(console.parse("RETURN 44 AS value // a comment with a semicolon ; here")).isTrue();
    assertThat(buffer.toString()).contains("44").doesNotContain("ERROR");

    buffer.setLength(0);
    assertThat(console.parse("MATCH (a:Person) -- (b:Person) RETURN count(a) AS value")).isTrue();
    assertThat(buffer.toString()).doesNotContain("ERROR");
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/9454">#9454</a>: with `set language = sqlscript`, `load` must
   * hand the whole file to the script engine, so a LET variable is still visible to the FOREACH that follows it.
   */
  @Test
  void loadSqlScriptKeepsLetVariablesAcrossStatements() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("create document type Src; create document type Dst; insert into Src set id = 1; insert into Src set id = 2"))
        .isTrue();
    assertThat(console.parse("set language = sqlscript")).isTrue();

    final File script = new File("./target/issue-9454.sql");
    try {
      Files.writeString(script.toPath(), """
          let $pp = select from Src;
          foreach ($p IN $pp) {
              insert into Dst set id = $p.id;
          }
          """);

      final StringBuilder buffer = new StringBuilder();
      console.setOutput(buffer::append);

      assertThat(console.parse("load " + script.getAbsolutePath())).isTrue();
      assertThat(buffer.toString()).doesNotContain("ERROR");

      assertThat(console.getDatabase().countType("Dst", true)).isEqualTo(2);
    } finally {
      script.delete();
    }
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/5457">...</a>: a script is loaded line by line, but a block comment can span
   * multiple lines.
   */
  @Test
  void loadScriptWithComments() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();

    final File script = new File("./target/issue-5457.sql");
    try {
      Files.writeString(script.toPath(), """
          /* a block comment
             spanning ; multiple lines */
          create document type Loaded;
          insert into Loaded set id = 55; -- a trailing ; comment
          """);

      final StringBuilder buffer = new StringBuilder();
      console.setOutput(buffer::append);

      assertThat(console.parse("load " + script.getAbsolutePath())).isTrue();
      assertThat(buffer.toString()).doesNotContain("ERROR");

      buffer.setLength(0);
      assertThat(console.parse("select from Loaded")).isTrue();
      assertThat(buffer.toString()).contains("55").doesNotContain("ERROR");
    } finally {
      script.delete();
    }
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/14435">#14435</a>: a back-tick quoted name is a name, so a
   * semicolon, an apostrophe or a comment marker in it neither cuts the statement nor swallows the ones that follow.
   */
  @Test
  void loadScriptWithBackTickQuotedNames() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();

    final File script = new File("./target/issue-14435.sql");
    try {
      Files.writeString(script.toPath(), """
          create document type T;
          insert into T set `a;b` = 1;
          insert into T set `it's` = 2;
          insert into T set `c -- d` = 3;
          insert into T set x = 4;
          """);

      final StringBuilder buffer = new StringBuilder();
      console.setOutput(buffer::append);

      assertThat(console.parse("load " + script.getAbsolutePath())).isTrue();
      assertThat(buffer.toString()).doesNotContain("ERROR");

      assertThat(console.getDatabase().countType("T", true)).isEqualTo(4);
      // EACH VALUE WAS STORED UNDER ITS WHOLE NAME
      try (final ResultSet result = console.getDatabase().query("sql", "select from T where `a;b` = 1 or `it's` = 2 or `c -- d` = 3")) {
        assertThat(result.stream().count()).isEqualTo(3);
      }
    } finally {
      script.delete();
    }
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/14435">#14435</a>: a Cypher name has no backslash escape, so
   * a name ending with a backslash is closed by the back-tick after it and the statement that follows still runs on its own.
   */
  @Test
  void cypherBackTickNameEndingWithABackslash() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("create vertex type P")).isTrue();
    assertThat(console.parse("set language = cypher")).isTrue();

    final StringBuilder buffer = new StringBuilder();
    console.setOutput(buffer::append);

    assertThat(console.parse("CREATE (:P {`k\\`: 1}); CREATE (:P {x: 2})")).isTrue();
    assertThat(buffer.toString()).doesNotContain("ERROR");
    assertThat(console.getDatabase().countType("P", true)).isEqualTo(2);
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/6439">...</a>: a script is loaded line by line, so a `CONTENT` clause whose JSON
   * object spans multiple lines must keep accumulating exactly like a multi-line block comment does, rather than being reported
   * as an unbalanced '{' on its first line - the closing '}' is simply on a line not read yet.
   */
  @Test
  void loadScriptWithMultiLineJsonContent() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();

    final File script = new File("./target/issue-6439.sql");
    try {
      Files.writeString(script.toPath(), """
          create document type Loaded;
          insert into Loaded content {
            "id": 66
          };
          """);

      final StringBuilder buffer = new StringBuilder();
      console.setOutput(buffer::append);

      assertThat(console.parse("load " + script.getAbsolutePath())).isTrue();
      assertThat(buffer.toString()).doesNotContain("ERROR");

      buffer.setLength(0);
      assertThat(console.parse("select from Loaded")).isTrue();
      assertThat(buffer.toString()).contains("66").doesNotContain("ERROR");
    } finally {
      script.delete();
    }
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/8275">...</a>: a script is loaded line by line, and the only
   * reasons {@code executeLoad} used to keep accumulating past one line were an open block comment or an unbalanced '{' - not
   * a statement missing its terminating ';'. A statement written over several lines with no brace in it therefore ran
   * truncated at the end of its first line: {@code UPDATE Doc SET data = 'x'} on its own updated every record, and
   * {@code WHERE id = 1;} then ran as a separate, meaningless command.
   */
  @Test
  void loadScriptWithMultiLineStatementNotSplitOnNewline() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("create document type Doc")).isTrue();
    assertThat(console.parse("insert into Doc set id = 1, data = 'a'")).isTrue();
    assertThat(console.parse("insert into Doc set id = 2, data = 'b'")).isTrue();

    final File script = new File("./target/issue-8275.sql");
    try {
      Files.writeString(script.toPath(), """
          UPDATE Doc SET data = 'x'
          WHERE id = 1;
          """);

      final StringBuilder buffer = new StringBuilder();
      console.setOutput(buffer::append);

      assertThat(console.parse("load " + script.getAbsolutePath())).isTrue();
      assertThat(buffer.toString()).doesNotContain("ERROR");

      buffer.setLength(0);
      assertThat(console.parse("select from Doc where id = 1")).isTrue();
      assertThat(buffer.toString()).contains("|data|x").doesNotContain("ERROR");

      // THE WHERE CLAUSE MUST HAVE APPLIED: id = 2 IS UNCHANGED, NOT ALSO OVERWRITTEN TO 'x'
      buffer.setLength(0);
      assertThat(console.parse("select from Doc where id = 2")).isTrue();
      assertThat(buffer.toString()).contains("|data|b").doesNotContain("|data|x").doesNotContain("ERROR");
    } finally {
      script.delete();
    }
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/8275">...</a>, the deliberate other side of the same fix
   * (found in review): {@code executeLoad} cannot tell a statement that merely omits its trailing ';' from one that
   * genuinely continues on the next line without parsing the target language's grammar, which this tokenizer does not do
   * for any of {@code load}'s languages. So ';' between statements is now required - the same contract mysql/psql/sqlite3
   * {@code .read} already have - and a script that relied on the line break alone to separate two statements now runs
   * them as one and gets a syntax error from the query engine, rather than the two commands it used to. Only the file's
   * last statement may still omit ';', which {@code loadScriptWithEmptyLinesDoesNotEchoEmptyPrompts} below still covers.
   */
  @Test
  void loadScriptRequiresASemicolonBetweenStatementsNotJustALineBreak() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();

    final File script = new File("./target/issue-8275-no-semicolon-between-statements.sql");
    try {
      Files.writeString(script.toPath(), """
          CREATE DOCUMENT TYPE Loaded2
          INSERT INTO Loaded2 SET id = 1;
          """);

      final StringBuilder buffer = new StringBuilder();
      console.setOutput(buffer::append);

      // The query engine's own parser refuses the merged text; load() catches that (not batch mode), reports it,
      // and keeps going, the same as any other statement error in a loaded script.
      assertThat(console.parse("load " + script.getAbsolutePath())).isTrue();
      assertThat(buffer.toString()).contains("ERROR").contains("mismatched input 'INSERT'");

      // Neither half of the merged text ran: the type was never created.
      buffer.setLength(0);
      assertThat(console.parse("select from Loaded2")).isTrue();
      assertThat(buffer.toString()).contains("ERROR").contains("was not found");
    } finally {
      script.delete();
    }
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/6439">...</a>: {@code executeLoad} re-buffers one statement at a time, resetting
   * after every executed command, so an unclosed '{' must be reported at its real position in the FILE - here line 4 - not at
   * "line 1" relative to the buffer that happened to be accumulating when the error was found.
   */
  @Test
  void unbalancedBraceInLoadedScriptReportsTheActualFileLine() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();

    final File script = new File("./target/issue-6439-load-line.sql");
    try {
      Files.writeString(script.toPath(), """
          create document type Loaded;
          insert into Loaded set id = 1;
          insert into Loaded set id = 2;
          insert into Loaded content {"a": 1
          """);

      final StringBuilder buffer = new StringBuilder();
      console.setOutput(buffer::append);

      assertThatThrownBy(() -> console.parse("load " + script.getAbsolutePath())).isInstanceOf(ConsoleException.class)
          .hasMessageContaining("line 4");

      // THE ERROR MUST BE REPORTED ONCE, NOT ONCE BY reportUnbalancedBrace() AND AGAIN BY THE GENERIC CATCH WRAPPING THE
      // "load" COMMAND DISPATCH (ISSUE #6439)
      final String output = buffer.toString();
      final String marker = "Unbalanced '{'";
      int occurrences = 0;
      for (int idx = output.indexOf(marker); idx != -1; idx = output.indexOf(marker, idx + marker.length()))
        ++occurrences;
      assertThat(occurrences).isEqualTo(1);
    } finally {
      script.delete();
    }
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/6372">...</a>: an empty line in a script loaded with LOAD must not echo an
   * empty prompt of its own - only the real commands are echoed.
   */
  @Test
  void loadScriptWithEmptyLinesDoesNotEchoEmptyPrompts() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();

    final File script = new File("./target/issue-6372.sql");
    try {
      Files.writeString(script.toPath(), """
          CREATE DOCUMENT TYPE Loaded;


          INSERT INTO Loaded SET id = 1;

          INSERT INTO Loaded SET id = 2
          """);

      final StringBuilder buffer = new StringBuilder();
      console.setOutput(buffer::append);

      assertThat(console.parse("load " + script.getAbsolutePath())).isTrue();

      final String output = buffer.toString();
      assertThat(output).doesNotContain("ERROR");

      // ONLY THE 3 REAL COMMANDS (CREATE, INSERT, INSERT) MUST BE ECHOED WITH A PROMPT - THE 3 EMPTY LINES IN
      // BETWEEN MUST NOT PRODUCE A PROMPT OF THEIR OWN
      final String marker = "{" + DB_NAME + "}> ";
      int promptCount = 0;
      for (int idx = output.indexOf(marker); idx != -1; idx = output.indexOf(marker, idx + marker.length()))
        ++promptCount;
      assertThat(promptCount).isEqualTo(3);

      buffer.setLength(0);
      assertThat(console.parse("select count(*) as count from Loaded")).isTrue();
      assertThat(buffer.toString()).contains("2");
    } finally {
      script.delete();
    }
  }

  @Test
  void listDatabases() throws Exception {
    assertThat(console.parse("list databases;")).isTrue();
  }

  @Test
  void connect() throws Exception {
    assertThat(console.parse("connect " + DB_NAME + ";info types")).isTrue();
  }

  @Test
  @DisabledOnOs({OS.WINDOWS})
  void localConnect() throws Exception {
    assertThat(console.parse("connect local:/" + absoluteDBPath + "/" + DB_NAME + ";info types", false)).isTrue();
  }

  @Test
  void setVerbose() throws Exception {
    assertThatThrownBy(() -> console.parse("set verbose = 2; close; connect " + DB_NAME + "XX")).isInstanceOf(DatabaseOperationException.class);
  }

  @Test
  void setLanguage() throws Exception {
    console.parse("connect " + DB_NAME + ";set language = sql; select 1");
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/6439">...</a>: `set language = 'sql'` used to store the value with its quotes,
   * and `'sql'.startsWith("sql")` is false, so TerminalParser.setLanguage() picked the non-SQL `//` comment marker. That left
   * `--` unrecognised, so the semicolon inside the comment below would have split the command in two instead of being dropped.
   */
  @Test
  void setLanguageWithQuotedSqlValueKeepsTheSqlCommentMarker() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("set language = 'sql'")).isTrue();

    final StringBuilder buffer = new StringBuilder();
    console.setOutput(buffer::append);

    assertThat(console.parse("select 11 as value -- a comment with a semicolon ; here")).isTrue();
    assertThat(buffer.toString()).contains("11").doesNotContain("ERROR");
  }

  @Test
  void setLanguageWithDoubleQuotedValueStripsTheQuotes() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("set language = \"sql\"")).isTrue();

    final StringBuilder buffer = new StringBuilder();
    console.setOutput(buffer::append);

    assertThat(console.parse("select 11 as value -- a comment with a semicolon ; here")).isTrue();
    assertThat(buffer.toString()).contains("11").doesNotContain("ERROR");
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/6439">...</a>: a SET value that starts with a quote character but never closes
   * it is always a typo, so it must be rejected instead of being stored half-quoted.
   */
  @Test
  void setWithMissingClosingQuoteIsRejected() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThatThrownBy(() -> console.parse("set language = 'sql")).isInstanceOf(ConsoleException.class)
        .hasMessageContaining("missing closing quote");
  }

  @Test
  void setWithMissingClosingDoubleQuoteIsRejected() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThatThrownBy(() -> console.parse("set language = \"sql")).isInstanceOf(ConsoleException.class)
        .hasMessageContaining("missing closing quote");
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/6439">...</a>: content trailing after a properly closed quote is a different
   * typo than a missing quote, and deserves a message that says so rather than "unbalanced".
   */
  @Test
  void setWithContentAfterClosingQuoteIsRejected() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThatThrownBy(() -> console.parse("set language = 'sql' extra")).isInstanceOf(ConsoleException.class)
        .hasMessageContaining("unexpected content after the closing quote");
  }

  @Test
  void setWithContentAfterClosingDoubleQuoteIsRejected() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThatThrownBy(() -> console.parse("set language = \"sql\" extra")).isInstanceOf(ConsoleException.class)
        .hasMessageContaining("unexpected content after the closing quote");
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/6439">...</a>: TerminalParser strips the escaping backslash from an escaped
   * inner quote before executeSet ever sees the value, so a value like this reaches stripMatchingQuotes as
   * {@code 'it's a test'} - indistinguishable from a real closing quote followed by trailing garbage that happens to also end
   * in a quote. It must still be accepted as the escaped value the user intended, not rejected.
   */
  @Test
  void setLanguageWithEscapedQuoteInsideValueIsPreserved() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();

    final StringBuilder buffer = new StringBuilder();
    console.setOutput(buffer::append);

    assertThat(console.parse("set language = 'it\\'s a test'")).isTrue();
    assertThat(buffer.toString()).contains("it's a test").doesNotContain("ERROR");
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/6439">...</a>: an unclosed '{' in a CONTENT clause used to swallow every
   * following command into one malformed statement, which then failed downstream with a confusing syntax error pointing at
   * text typed several statements earlier. The commands before the corrupted one must still run, and the corrupted tail must
   * be reported clearly instead of being forwarded to the query engine.
   */
  @Test
  void unbalancedOpeningBraceRunsEarlierCommandsThenReportsTheCorruptedTail() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();

    final StringBuilder buffer = new StringBuilder();
    console.setOutput(buffer::append);

    assertThatThrownBy(
        () -> console.parse("select 11 as value; insert into doc content {\"a\": 1 ; select 99999 as value"))
        .isInstanceOf(ConsoleException.class)
        .hasMessageContaining("Unbalanced '{'");

    // "select 99999" IS PART OF THE CORRUPTED TAIL, GLUED TO THE MALFORMED CONTENT CLAUSE BY THE UNCLOSED '{': IT MUST NEVER
    // REACH THE QUERY ENGINE, NOT EVEN AS A DIGIT SUBSTRING OF A LARGER MATCHED NUMBER
    final String output = buffer.toString();
    assertThat(output).contains("11").contains("ERROR").doesNotContain("99999");
  }

  @Test
  void createClass() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("create document type Person")).isTrue();

    final StringBuilder buffer = new StringBuilder();
    console.setOutput(buffer::append);
    assertThat(console.parse("info types")).isTrue();
    assertThat(buffer.toString().contains("Person")).isTrue();

    buffer.setLength(0);
    assertThat(console.parse("info type Person")).isTrue();
    assertThat(buffer.toString().contains("DOCUMENT TYPE 'Person'")).isTrue();
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/5931">...</a>
   */
  @Test
  void infoTypeWithQuoteInName() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("CREATE DOCUMENT TYPE `a\"b`")).isTrue();

    final StringBuilder buffer = new StringBuilder();
    console.setOutput(buffer::append);
    assertThat(console.parse("info type a\"b")).isTrue();
    assertThat(buffer.toString()).contains("DOCUMENT TYPE 'a\"b'").doesNotContain("ERROR");
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/5929">...</a>
   */
  @Test
  void progressBarClampsPercentageAboveHundred() {
    assertThat(Console.formatProgressLine("import", "loading", 1, 2, 110)).contains("|" + "=".repeat(20) + "| 110%");
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/5928">...</a>
   */
  @Test
  void systemPropertyArgumentWithoutValueDoesNotCrash() throws Exception {
    final String key = "arcadedb.test.issue5928";
    try {
      assertThatCode(() -> Console.execute(new String[] { "-D" + key + "=", "-b" })).doesNotThrowAnyException();
      assertThat(System.getProperty(key)).isEqualTo("");

      System.clearProperty(key);

      assertThatCode(() -> Console.execute(new String[] { "-D" + key, "-b" })).doesNotThrowAnyException();
      assertThat(System.getProperty(key)).isEqualTo("");
    } finally {
      System.clearProperty(key);
    }
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/5928">...</a>: a value containing further '=' characters must be kept whole,
   * not truncated at the second one.
   */
  @Test
  void systemPropertyArgumentWithEmbeddedEqualsKeepsFullValue() throws Exception {
    final String key = "arcadedb.test.issue5928.multi";
    try {
      assertThatCode(() -> Console.execute(new String[] { "-D" + key + "=bar=baz", "-b" })).doesNotThrowAnyException();
      assertThat(System.getProperty(key)).isEqualTo("bar=baz");
    } finally {
      System.clearProperty(key);
    }
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/5928">...</a>: an argument with no key at all ('-D' alone or '-D=value') must
   * not crash the console with IllegalArgumentException from System.setProperty.
   */
  @Test
  void systemPropertyArgumentWithoutKeyDoesNotCrash() throws Exception {
    assertThatCode(() -> Console.execute(new String[] { "-D", "-b" })).doesNotThrowAnyException();
    assertThatCode(() -> Console.execute(new String[] { "-D=value", "-b" })).doesNotThrowAnyException();
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/6392">...</a>: SET used to split the argument on every '=', so a value that
   * contains one (a connection string, a base64 padding, a date pattern) was rejected as a syntax error. It is the same rule
   * already fixed for the `-D<key>=<value>` arguments in #5928.
   */
  @Test
  void setKeepsAValueContainingTheSeparator() throws Exception {
    try {
      assertThat(console.parse("set " + GlobalConfiguration.SERVER_BACKUP_DIRECTORY.getKey() + " = ./target/backups?a=b")).isTrue();
      assertThat(GlobalConfiguration.SERVER_BACKUP_DIRECTORY.getValueAsString()).isEqualTo("./target/backups?a=b");
    } finally {
      GlobalConfiguration.SERVER_BACKUP_DIRECTORY.reset();
    }
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/6392">...</a>: an empty value dropped the trailing token, leaving a single part
   * that was rejected instead of clearing the setting.
   */
  @Test
  void setAcceptsAnEmptyValue() throws Exception {
    try {
      assertThat(console.parse("set " + GlobalConfiguration.SERVER_BACKUP_DIRECTORY.getKey() + " =")).isTrue();
      assertThat(GlobalConfiguration.SERVER_BACKUP_DIRECTORY.getValueAsString()).isEmpty();
    } finally {
      GlobalConfiguration.SERVER_BACKUP_DIRECTORY.reset();
    }
  }

  @Test
  void setStillWorksWithAPlainValue() throws Exception {
    assertThatCode(() -> console.parse("set limit = 7")).doesNotThrowAnyException();
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/6392">...</a>: what is still malformed must stay malformed, and the message says
   * which half is missing so the user does not have to guess.
   */
  @Test
  void setWithoutTheSeparatorIsRejected() {
    assertThatThrownBy(() -> console.parse("set limit")).isInstanceOf(ConsoleException.class)
        .hasMessageContaining("Invalid syntax for SET, use");
  }

  @Test
  void setWithoutAKeyIsRejected() {
    assertThatThrownBy(() -> console.parse("set = 7")).isInstanceOf(ConsoleException.class).hasMessageContaining("missing name");
    assertThatThrownBy(() -> console.parse("set    = 7")).isInstanceOf(ConsoleException.class).hasMessageContaining("missing name");
  }

  /**
   * The setting names are ASCII, so their case must fold in English: with a Turkish default locale the dotless lowercase of 'I'
   * used to make `LIMIT` miss its own branch and fall through to the global configuration.
   */
  @Test
  void setNameIsFoldedInEnglishWhateverTheDefaultLocale() throws Exception {
    final Locale defaultLocale = Locale.getDefault();
    final StringBuilder buffer = new StringBuilder();
    console.setOutput(buffer::append);
    try {
      Locale.setDefault(Locale.forLanguageTag("tr-TR"));
      console.parse("set LIMIT = 7");
    } finally {
      Locale.setDefault(defaultLocale);
    }
    assertThat(buffer.toString()).contains("Set new limit to 7");
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/5927">...</a>
   */
  @Test
  void listDatabasesOnFreshInstallDoesNotThrow() throws Exception {
    final File freshRoot = new File("./target/fresh-install-5927");
    FileUtils.deleteRecursively(freshRoot);
    assertThat(freshRoot.mkdirs()).isTrue();

    final String previousRootPath = GlobalConfiguration.SERVER_ROOT_PATH.getValueAsString();
    GlobalConfiguration.SERVER_ROOT_PATH.setValue(freshRoot.getAbsolutePath());
    try {
      assertThat(new File(freshRoot, "databases").exists()).isFalse();

      final Console freshConsole = new Console();
      try {
        assertThatCode(() -> freshConsole.parse("list databases")).doesNotThrowAnyException();
      } finally {
        freshConsole.close();
      }
    } finally {
      GlobalConfiguration.SERVER_ROOT_PATH.setValue(previousRootPath);
      FileUtils.deleteRecursively(freshRoot);
    }
  }

  @Test
  void insertAndSelectRecord() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("create document type Person")).isTrue();
    assertThat(console.parse("insert into Person set name = 'Jay', lastname='Miner'")).isTrue();

    final StringBuilder buffer = new StringBuilder();
    console.setOutput(buffer::append);
    assertThat(console.parse("select from Person")).isTrue();
    assertThat(buffer.toString().contains("Jay")).isTrue();
  }

  @Test
  void insertAndRollback() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("begin")).isTrue();
    assertThat(console.parse("create document type Person")).isTrue();
    assertThat(console.parse("insert into Person set name = 'Jay', lastname='Miner'")).isTrue();
    assertThat(console.parse("rollback")).isTrue();

    final StringBuilder buffer = new StringBuilder();
    console.setOutput(buffer::append);
    assertThat(console.parse("select from Person")).isTrue();
    assertThat(buffer.toString().contains("Jay")).isFalse();
  }

  @Test
  void help() throws Exception {
    final StringBuilder buffer = new StringBuilder();
    console.setOutput(buffer::append);
    assertThat(console.parse("?")).isTrue();
    assertThat(buffer.toString().contains("quit")).isTrue();
  }

  @Test
  void infoError() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThatThrownBy(() -> assertThat(console.parse("info blablabla")).isTrue()).isInstanceOf(ConsoleException.class);
  }

  @Test
  void allRecordTypes() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("create document type D")).isTrue();
    assertThat(console.parse("create vertex type V")).isTrue();
    assertThat(console.parse("create edge type E")).isTrue();

    assertThat(console.parse("insert into D set name = 'Jay', lastname='Miner'")).isTrue();
    assertThat(console.parse("insert into V set name = 'Jay', lastname='Miner'")).isTrue();
    assertThat(console.parse("insert into V set name = 'John', lastname='Red'")).isTrue();
    assertThat(
        console.parse("create edge E from (select from V where name ='Jay') to (select from V where name ='John')")).isTrue();

    final StringBuilder buffer = new StringBuilder();
    console.setOutput(buffer::append);
    assertThat(console.parse("select from D")).isTrue();
    assertThat(buffer.toString().contains("Jay")).isTrue();

    assertThat(console.parse("select from V")).isTrue();
    assertThat(console.parse("select from E")).isTrue();
    assertThat(buffer.toString().contains("John")).isTrue();
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/691">...</a>
   */
  @Test
  void notStringProperties() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("CREATE VERTEX TYPE v")).isTrue();
    assertThat(console.parse("CREATE PROPERTY v.s STRING")).isTrue();
    assertThat(console.parse("CREATE PROPERTY v.i INTEGER")).isTrue();
    assertThat(console.parse("CREATE PROPERTY v.b BOOLEAN")).isTrue();
    assertThat(console.parse("CREATE PROPERTY v.sh SHORT")).isTrue();
    assertThat(console.parse("CREATE PROPERTY v.d DOUBLE")).isTrue();
    assertThat(console.parse("CREATE PROPERTY v.da DATETIME")).isTrue();

    final StringBuilder buffer = new StringBuilder();
    console.setOutput(buffer::append);
    assertThat(console.parse("CREATE VERTEX v SET s=\"abc\", i=1, b=true, sh=2, d=3.5, da=\"2022-12-20 18:00\"")).isTrue();
    assertThat(buffer.toString().contains("true")).isTrue();
  }

  @Test
  void userMgmtLocalError() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThatThrownBy(() -> assertThat(console.parse("create user albert identified by einstein")).isTrue()).isInstanceOf(Exception.class);

    assertThatThrownBy(() -> assertThat(console.parse("drop user jack")).isTrue()).isInstanceOf(Exception.class);
  }

  @Test
  void importNeo4jConsoleOK() throws Exception {
    final String DATABASE_PATH = "testNeo4j";

    final Console newConsole = new Console();
    newConsole.parse("create database " + DATABASE_PATH + ";import database file://src/test/resources/neo4j-export-mini.neo");
    newConsole.close();

    try (final DatabaseFactory factory = new DatabaseFactory("./target/databases/" + DATABASE_PATH)) {
      try (final Database database = factory.open()) {
        final DocumentType personType = database.getSchema().getType("User");
        assertThat(personType).isNotNull();
        assertThat(database.countType("User", true)).isEqualTo(3);

        final IndexCursor cursor = database.lookupByKey("User", "id", "0");
        assertThat(cursor.hasNext()).isTrue();
        final Vertex v = cursor.next().asVertex();
        assertThat(v.get("name")).isEqualTo("Adam");
        assertThat(new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss").format(v.getLong("born"))).isEqualTo("2015-07-04T19:32:24");

        final Map<String, Object> place = (Map<String, Object>) v.get("place");
        assertThat(((Number) place.get("latitude")).doubleValue()).isEqualTo(33.46789);
        assertThat(place.get("height")).isNull();

        assertThat(v.get("kids")).isEqualTo(Arrays.asList("Sam", "Anna", "Grace"));

        final DocumentType friendType = database.getSchema().getType("KNOWS");
        assertThat(friendType).isNotNull();
        assertThat(database.countType("KNOWS", true)).isEqualTo(1);

        final Iterator<Edge> relationships = v.getEdges(Vertex.DIRECTION.OUT, "KNOWS").iterator();
        assertThat(relationships.hasNext()).isTrue();
        final Edge e = relationships.next();

        assertThat(e.get("since")).isEqualTo(1993);
        assertThat(e.get("bffSince")).isEqualTo("P5M1DT12H");
      }
    }
  }

  @Test
  void importCSVConsoleOK() throws Exception {
    final String DATABASE_PATH = "testCSV";

    final Console newConsole = new Console();
    newConsole.parse("create database " + DATABASE_PATH);
    newConsole.parse("set arcadedb.asyncWorkerThreads = 1");
    newConsole.parse("import database with "//
        + "vertices = `file://src/test/resources/nodes.csv`,"//
        + "verticesHeader = 'id',"//
        + "verticesSkipEntries = 0,"//
        + "vertexType = 'Page',"//
        + "typeIdProperty = 'id',"//
        + "typeIdUnique = true,"//
        + "typeIdType = 'long',"//
        + "edges = `file://src/test/resources/edges.csv`,"//
        + "edgesHeader = 'from,to',"//
        + "edgesSkipEntries = 0,"//
        + "edgeType = 'Links',"//
        + "edgeFromField = 'from'," //
        + "edgeToField = 'to'" //
    );
    newConsole.close();

    int vertices = 0;
    long edges = 0;

    try (final DatabaseFactory factory = new DatabaseFactory("./target/databases/" + DATABASE_PATH)) {
      try (final Database database = factory.open()) {
        for (Iterator<Record> it = database.iterateType("Page", true); it.hasNext(); ) {
          final Vertex rec = it.next().asVertex();
          ++vertices;
          edges += rec.countEdges(Vertex.DIRECTION.OUT, "Links");
        }
      }
    }

    assertThat(vertices).isEqualTo(101);
    assertThat(edges).isEqualTo(141);
  }

  @Test
  void nullValues() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("create document type Person")).isTrue();
    assertThat(console.parse("insert into Person set name = 'Jay', lastname='Miner', nothing = null")).isTrue();
    assertThat(console.parse("insert into Person set name = 'Thom', lastname='Yorke', nothing = 'something'")).isTrue();

    {
      final StringBuilder buffer = new StringBuilder();
      console.setOutput(buffer::append);
      assertThat(console.parse("select from Person where nothing is null")).isTrue();
      assertThat(buffer.toString().contains("<null>")).isTrue();
    }
    {
      final StringBuilder buffer = new StringBuilder();
      console.setOutput(buffer::append);
      assertThat(console.parse("select nothing, lastname, name from Person where nothing is null")).isTrue();
      assertThat(buffer.toString().contains("<null>")).isTrue();
    }
    {
      final StringBuilder buffer = new StringBuilder();
      console.setOutput(buffer::append);
      assertThat(console.parse("select nothing, lastname, name from Person")).isTrue();
      assertThat(buffer.toString().contains("<null>")).isTrue();
    }
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/726">...</a>
   */
  @Test
  void projectionOrder() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("create document type Order")).isTrue();
    assertThat(console.parse(
        "insert into Order set processor = 'SIR1LRM-7.1', vstart = '20220319_002624.404379', vstop = '20220319_002826.525650', status = 'PENDING'")).isTrue();

    {
      final StringBuilder buffer = new StringBuilder();
      console.setOutput(buffer::append);
      assertThat(console.parse("select processor, vstart, vstop, pstart, pstop, status, node from Order")).isTrue();

      int pos = buffer.toString().indexOf("processor");
      assertThat(pos > -1).isTrue();
      pos = buffer.toString().indexOf("vstart", pos);
      assertThat(pos > -1).isTrue();
      pos = buffer.toString().indexOf("vstop", pos);
      assertThat(pos > -1).isTrue();
      pos = buffer.toString().indexOf("pstart", pos);
      assertThat(pos > -1).isTrue();
      pos = buffer.toString().indexOf("pstop", pos);
      assertThat(pos > -1).isTrue();
      pos = buffer.toString().indexOf("status", pos);
      assertThat(pos > -1).isTrue();
      pos = buffer.toString().indexOf("node", pos);
      assertThat(pos > -1).isTrue();
    }
  }

  @Test
  void asyncMode() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("create document type D")).isTrue();
    assertThat(console.parse("create vertex type V")).isTrue();
    assertThat(console.parse("create edge type E")).isTrue();

    assertThat(console.parse("insert into D set name = 'Jay', lastname='Miner'")).isTrue();

    int asyncOperations = (int) ((DatabaseAsyncExecutorImpl) ((DatabaseInternal) console.getDatabase()).async()).getStats().scheduledTasks;
    assertThat(asyncOperations).isEqualTo(0);

    assertThat(console.parse("set asyncMode = true")).isTrue();

    assertThat(console.parse("insert into V set name = 'Jay', lastname='Miner'")).isTrue();
    assertThat(console.parse("insert into V set name = 'John', lastname='Red'")).isTrue();

    assertThat(console.parse("set asyncMode = false")).isTrue();

    asyncOperations = (int) ((DatabaseAsyncExecutorImpl) ((DatabaseInternal) console.getDatabase()).async()).getStats().scheduledTasks;
    assertThat(asyncOperations).isEqualTo(2);
  }

  @Test
  void batchMode() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("create document type D")).isTrue();
    assertThat(console.parse("create vertex type V")).isTrue();
    assertThat(console.parse("create edge type E")).isTrue();

    assertThat(console.parse("set transactionBatchSize = 2")).isTrue();

    assertThat(console.parse("insert into D set name = 'Jay', lastname='Miner'")).isTrue();
    assertThat(console.currentOperationsInBatch).isEqualTo(1);

    assertThat(((DatabaseInternal) console.getDatabase()).getTransaction().isActive()).isTrue();
    assertThat(((DatabaseInternal) console.getDatabase()).getTransaction().getModifiedPages() > 0).isTrue();

    assertThat(console.parse("insert into V set name = 'Jay', lastname='Miner'")).isTrue();
    assertThat(console.currentOperationsInBatch).isEqualTo(2);
    assertThat(console.parse("insert into V set name = 'John', lastname='Red'")).isTrue();
    assertThat(console.currentOperationsInBatch).isEqualTo(1);

    assertThat(console.parse("set transactionBatchSize = 0")).isTrue();
  }

  @Test
  void load() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("load " + new File("src/test/resources/console-batch.sql").toString().replace('\\', '/'))).isTrue();

    final String[] urls = new String[] { "http://arcadedb.com", "https://www.arcadedb.com", "file://this/is/myfile.txt" };

    // VALIDATE WITH PLAIN JAVA REGEXP FIRST
    for (String url : urls)
      assertThat(url.matches("^([a-zA-Z]{1,15}:)(\\/\\/)?[^\\s\\/$.?#].[^\\s]*$")).as("Cannot validate URL: " + url).isTrue();

    // VALIDATE WITH DATABASE SCHEMA
    for (String url : urls)
      console.getDatabase().newDocument("doc").set("uri1", url).validate();
  }

  @Test
  void customPropertyInSchema() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("CREATE DOCUMENT TYPE doc;")).isTrue();
    assertThat(console.parse("CREATE PROPERTY doc.prop STRING;")).isTrue();
    assertThat(console.parse("ALTER PROPERTY doc.prop CUSTOM test = true;")).isTrue();
    assertThat(console.getDatabase().getSchema().getType("doc").getProperty("prop").getCustomValue("test")).isEqualTo(true);

    assertThat(console.getDatabase().query("sql", "SELECT properties.custom.test[0].type() as type FROM schema:types").next()
        .<String>getProperty("type")).isEqualTo(Type.BOOLEAN.name().toUpperCase());

    assertThat(console.getDatabase().command("sql", "SELECT properties.custom.test[0].type() as type FROM schema:types").next()
        .<String>getProperty("type")).isEqualTo(Type.BOOLEAN.name().toUpperCase());
  }

  /**
   * Test case for <a href="https://github.com/ArcadeData/arcadedb/issues/885">...</a>
   */
  @Test
  void notNullProperties() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("CREATE DOCUMENT TYPE doc;")).isTrue();
    assertThat(console.parse("CREATE PROPERTY doc.prop STRING (notnull);")).isTrue();
    assertThat(console.getDatabase().getSchema().getType("doc").getProperty("prop").isNotNull()).isTrue();

    assertThat(console.parse("INSERT INTO doc set a = null;")).isTrue();

    final StringBuilder buffer = new StringBuilder();
    console.setOutput(buffer::append);
    assertThat(console.parse("INSERT INTO doc set prop = null;")).isTrue();

    int pos = buffer.toString().indexOf("ValidationException");
    assertThat(pos > -1).isTrue();

    assertThat(console.getDatabase().query("sql", "SELECT FROM doc").nextIfAvailable().<String>getProperty("prop")).isNull();
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/958">...</a>
   */
  @Test
  void percentWildcardInQuery() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("create document type Person")).isTrue();
    assertThat(console.parse("insert into Person set name = 'Jay', lastname='Miner', nothing = null")).isTrue();
    assertThat(console.parse("insert into Person set name = 'Thom', lastname='Yorke', nothing = 'something'")).isTrue();

    {
      final StringBuilder buffer = new StringBuilder();
      console.setOutput(buffer::append);
      assertThat(console.parse("select from Person where name like 'Thom%'")).isTrue();
      assertThat(buffer.toString().contains("Yorke")).isTrue();
    }

    {
      final StringBuilder buffer = new StringBuilder();
      console.setOutput(buffer::append);
      assertThat(console.parse("select from Person where not ( name like 'Thom%' )")).isTrue();
      assertThat(buffer.toString().contains("Miner")).isTrue();
    }
  }

  /**
   *
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/1760">...</a>
   */
  @Test
  void duplicateEntries() throws Exception {
    FileUtils.deleteRecursively(new File("./target/databases/duptest"));
    assertThat(console.parse("create database duptest")).isTrue();

    assertThat(console.parse("CREATE DOCUMENT TYPE doc")).isTrue();
    assertThat(console.parse("CREATE PROPERTY doc.num LONG")).isTrue();
    assertThat(console.parse("CREATE INDEX ON doc (num) NOTUNIQUE")).isTrue();

    assertThat(console.parse("INSERT INTO doc SET num = 1")).isTrue();
    assertThat(console.parse("INSERT INTO doc SET num = 2")).isTrue();
    assertThat(console.parse("INSERT INTO doc SET num = 2")).isTrue();

    assertThat(console.getDatabase().query("sql", "SELECT count(*) AS count FROM index:`doc[num]`").next()
        .<Long>getProperty("count")).isEqualTo(3);
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/6827">...</a>: a backslash could not be typed from the console at all.
   * The parser consumed one level of escaping before the statement reached the engine, and the engine's own string
   * literals require `\\` for a literal backslash - so the correctly escaped `'C:\\\\Users\\\\bob'` arrived at the engine as
   * `'C:\\Users\\bob'` and failed to even tokenize, while the under-escaped `'C:\\Users\\bob'` arrived as `'C:Usersbob'` and
   * was stored, wrong, with no warning at all.
   */
  @Test
  void aBackslashSurvivesTheConsoleAndReachesTheEngine() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("create document type Doc")).isTrue();
    assertThat(console.parse("insert into Doc set winPath = 'C:\\\\Users\\\\bob', re = '\\\\d+'")).isTrue();

    final Result record = console.getDatabase().query("sql", "select winPath, re from Doc").next();
    assertThat(record.<String>getProperty("winPath")).isEqualTo("C:\\Users\\bob");
    assertThat(record.<String>getProperty("re")).isEqualTo("\\d+");
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/6827">...</a>: the parser is only half of the interactive path. jline
   * unescapes the accepted line itself, before the parser sees it, so a Windows path typed at the prompt still lost a
   * level of escaping after the parser stopped consuming one. What that costs, and why turning it off is a gain rather
   * than a trade, is pinned in {@code org.jline.reader.impl.JLineEscapeStrippingContractTest}; this asserts the console
   * actually asks for it.
   */
  @Test
  void theLineReaderDoesNotUnescapeTheAcceptedLine() throws Exception {
    assertThat(console.getLineReader().isSet(LineReader.Option.DISABLE_EVENT_EXPANSION))
        .as("jline would otherwise eat one level of backslash escaping, and expand `!` inside `!=`, before the "
            + "statement reaches the query engine")
        .isTrue();
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/6828">...</a>: `close()` ran four steps under one
   * `catch (Throwable) { // IGNORE }` and the first one committed on a batch counter that nothing reset. Once the
   * transaction is gone - here through an explicit `commit` - that first step threw and took the terminal flush, the
   * database close and the factory close down with it.
   */
  @Test
  void closeStillReleasesTheDatabaseAfterAnExplicitCommitEndedTheBatch() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("create document type Doc")).isTrue();
    assertThat(console.parse("set transactionBatchSize = 100")).isTrue();
    assertThat(console.parse("insert into Doc set n = 1")).isTrue();
    assertThat(console.parse("commit")).isTrue();

    assertThat(console.currentOperationsInBatch).as("the committed batch must not be committed a second time").isZero();

    console.close();

    assertThat(console.getDatabase()).as("close() must release the database even when the first step fails").isNull();
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/6828">...</a>: the same defect on the default batch path, where `exit`
   * closes the database and nulls the proxy before the `finally console.close()` runs, so the stale counter made the
   * first step throw a NullPointerException.
   */
  @Test
  void closeAfterExitIsANoOpRatherThanANullPointer() throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("create document type Doc")).isTrue();
    assertThat(console.parse("set transactionBatchSize = 100")).isTrue();
    assertThat(console.parse("insert into Doc set n = 1")).isTrue();
    assertThat(console.parse("exit")).isFalse();

    assertThat(console.getDatabase()).isNull();
    assertThat(console.currentOperationsInBatch).isZero();
    assertThatCode(() -> console.close()).doesNotThrowAnyException();
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/6830">...</a>: `connect remote:` split the credentials on a single space
   * and demanded exactly three tokens, so a run of blanks and a password containing a space - both of which the server
   * accepts - failed with "URL username and password are missing", pointing the user at the wrong problem.
   */
  @Test
  void connectAcceptsExtraBlanksAndReportsWhichHalfIsMissing() throws Exception {
    // NOTHING IS CONTACTED HERE: RemoteDatabase RESOLVES THE SERVER LAZILY, SO THIS EXERCISES THE PARSING ALONE. BOTH
    // FORMS USED TO FAIL WITH "URL username and password are missing" ALTHOUGH BOTH VALUES ARE PRESENT
    assertThatCode(() -> console.parse("connect remote:localhost:1/mydb  root   secret")).doesNotThrowAnyException();
    assertThat(console.getDatabase().getName()).isEqualTo("mydb");
    assertThat(console.parse("close")).isTrue();

    assertThatCode(() -> console.parse("connect remote:localhost:1/mydb root my pass phrase")).doesNotThrowAnyException();
    assertThat(console.getDatabase().getName()).isEqualTo("mydb");
    assertThat(console.parse("close")).isTrue();

    assertThatThrownBy(() -> console.parse("connect remote:localhost:1/mydb"))
        .hasMessageContaining("User name is missing");
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/15803">...</a>: a remote URL with no port goes to the default one. The
   * host is one that never resolves (RFC 6761), so whatever listens on 2480 of this machine is not contacted.
   */
  @Test
  void aRemoteUrlWithoutAPortUsesTheDefaultOne() throws Exception {
    for (final String prefix : new String[] { "remote:", "remote://" }) {
      assertThat(console.parse("connect " + prefix + "arcadedb.invalid/mydb root secret")).isTrue();
      assertThat(console.getDatabase().getDatabasePath()).isEqualTo("http://arcadedb.invalid:2480/mydb");
      assertThat(console.parse("close")).isTrue();
    }
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/6827">...</a>: a script replayed with `load` lost its backslashes too.
   * The reader compensated for the parser by doubling every `\\` it read, which cancelled out only for an EVEN number of
   * them - a lone backslash was still swallowed - and did nothing about the level the parser consumed from the rest.
   */
  @Test
  void aLoadedScriptKeepsItsBackslashes() throws Exception {
    final File script = new File("./target/issue6827-load.sql");
    Files.writeString(script.toPath(), """
        CREATE DOCUMENT TYPE Loaded;
        INSERT INTO Loaded SET winPath = 'C:\\\\Users\\\\bob', re = '\\\\d+';
        """);
    try {
      assertThat(console.parse("connect " + DB_NAME)).isTrue();
      assertThat(console.parse("load " + script.getAbsolutePath().replace('\\', '/'))).isTrue();

      final Result record = console.getDatabase().query("sql", "select winPath, re from Loaded").next();
      assertThat(record.<String>getProperty("winPath")).isEqualTo("C:\\Users\\bob");
      assertThat(record.<String>getProperty("re")).isEqualTo("\\d+");
    } finally {
      script.delete();
    }
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/6829">...</a>: without a terminal to type into, an omitted password is
   * still an error - but it names what is missing instead of claiming the user name is missing too.
   */
  @Test
  void connectWithoutAPasswordAndWithoutATerminalSaysSo() {
    assertThatThrownBy(() -> console.parse("connect remote:localhost:1/mydb root"))
        .hasMessageContaining("Password for user 'root' is missing");
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/6829">...</a>: a malformed remote URL used to be reported by echoing the
   * whole argument back, password and all - into the interactive output, and into the build log in batch mode, where it
   * outlives the session just like the history file does. The message must name the address and nothing else.
   */
  @Test
  void aMalformedRemoteUrlIsReportedWithoutTheInlinePassword() throws Exception {
    final StringBuilder buffer = new StringBuilder();
    console.setOutput(buffer::append);

    // NO DATABASE IN THE URL, WHICH `connect` REQUIRES: THE ADDRESS FAILS TO SPLIT
    assertThatThrownBy(() -> console.parse("connect remote:localhost:1 root MySecret1!"))
        .hasMessageContaining("localhost:1")
        .hasMessageNotContaining("MySecret1!");

    assertThat(buffer.toString()).as("the reported error reaches the output too").doesNotContain("MySecret1!");
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/11512">#11512</a>: a result rendered in expand mode printed
   * `limit + 3` records and never said it was truncated, while the table mode printed exactly `limit` and the notice.
   */
  @Test
  void expandedResultSetHonoursTheLimitAndSaysItWasTruncated() throws Exception {
    final String output = runExpandedSelect(12, 5);

    assertThat(countExpandedRecords(output)).as("the expand mode must show exactly `limit` records").isEqualTo(5);
    assertThat(output).contains("LIMIT EXCEEDED: result set contains more items not displayed (limit=5)");
  }

  /**
   * Same query, same limit, both render modes: the number of records a limit admits must not depend on the way they are rendered.
   */
  @Test
  void expandedAndTableModeAgreeOnTheNumberOfDisplayedRecords() throws Exception {
    prepareTypeWithRows(12);

    final String expanded = runSelect(5, true);
    final String table = runSelect(5, false);

    assertThat(table).contains("LIMIT EXCEEDED: result set contains more items not displayed (limit=5)");
    assertThat(countTableRecords(table)).isEqualTo(5).isEqualTo(countExpandedRecords(expanded));
  }

  /**
   * A result with exactly `limit` records is complete: nothing was left out, so there is no notice to give.
   */
  @Test
  void expandedResultSetWithExactlyTheLimitPrintsNoNotice() throws Exception {
    final String output = runExpandedSelect(5, 5);

    assertThat(countExpandedRecords(output)).isEqualTo(5);
    assertThat(output).doesNotContain("LIMIT EXCEEDED");
  }

  /**
   * One record more than the limit is the smallest truncated result.
   */
  @Test
  void expandedResultSetWithOneRecordOverTheLimitIsTruncated() throws Exception {
    final String output = runExpandedSelect(6, 5);

    assertThat(countExpandedRecords(output)).isEqualTo(5);
    assertThat(output).contains("LIMIT EXCEEDED: result set contains more items not displayed (limit=5)");
  }

  @Test
  void expandedResultSetUnderTheLimitPrintsEverythingAndNoNotice() throws Exception {
    final String output = runExpandedSelect(3, 5);

    assertThat(countExpandedRecords(output)).isEqualTo(3);
    assertThat(output).doesNotContain("LIMIT EXCEEDED");
  }

  @Test
  void expandedResultSetWithTheLimitOfOneShowsOnlyTheFirstRecord() throws Exception {
    final String output = runExpandedSelect(4, 1);

    assertThat(countExpandedRecords(output)).isEqualTo(1);
    assertThat(output).contains("LIMIT EXCEEDED: result set contains more items not displayed (limit=1)");
  }

  /**
   * A negative limit is how the console is told not to cap the output.
   */
  @Test
  void expandedResultSetWithoutALimitPrintsEverything() throws Exception {
    final String output = runExpandedSelect(30, -1);

    assertThat(countExpandedRecords(output)).isEqualTo(30);
    assertThat(output).doesNotContain("LIMIT EXCEEDED");
  }

  /**
   * The default limit (20) used to print 23 expanded records.
   */
  @Test
  void expandedResultSetHonoursTheDefaultLimit() throws Exception {
    prepareTypeWithRows(40);
    final StringBuilder buffer = new StringBuilder();
    console.setOutput(buffer::append);

    assertThat(console.parse("set expandResultSet = true")).isTrue();
    buffer.setLength(0);
    assertThat(console.parse("select from T")).isTrue();

    assertThat(countExpandedRecords(buffer.toString())).isEqualTo(20);
    assertThat(buffer.toString()).contains("LIMIT EXCEEDED: result set contains more items not displayed (limit=20)");
  }

  /**
   * A limit of zero admits no record at all, and the result is not empty, so the notice is due.
   */
  @Test
  void expandedResultSetWithAZeroLimitPrintsNoRecordButTheNotice() throws Exception {
    final String output = runExpandedSelect(3, 0);

    assertThat(countExpandedRecords(output)).isZero();
    assertThat(output).contains("LIMIT EXCEEDED: result set contains more items not displayed (limit=0)");
  }

  @Test
  void expandedEmptyResultSetPrintsNoRecordAndNoNotice() throws Exception {
    final String output = runExpandedSelect(0, 5);

    assertThat(countExpandedRecords(output)).isZero();
    assertThat(output).doesNotContain("LIMIT EXCEEDED");
  }

  private String runExpandedSelect(final int rows, final int limit) throws Exception {
    prepareTypeWithRows(rows);
    return runSelect(limit, true);
  }

  private String runSelect(final int limit, final boolean expand) throws Exception {
    final StringBuilder buffer = new StringBuilder();
    console.setOutput(buffer::append);

    assertThat(console.parse("set expandResultSet = " + expand)).isTrue();
    assertThat(console.parse("set limit = " + limit)).isTrue();
    // ONLY WHAT THE SELECT PRINTS IS UNDER TEST, NOT THE ECHO OF THE TWO SETTINGS ABOVE
    buffer.setLength(0);
    assertThat(console.parse("select from T")).isTrue();
    return buffer.toString();
  }

  private void prepareTypeWithRows(final int rows) throws Exception {
    assertThat(console.parse("connect " + DB_NAME)).isTrue();
    assertThat(console.parse("create document type T")).isTrue();
    if (rows > 0)
      console.getDatabase().transaction(() -> {
        for (int i = 0; i < rows; i++)
          console.getDatabase().newDocument("T").set("id", i).save();
      });
  }

  private static int countExpandedRecords(final String output) {
    return countOccurrences(output, "DOCUMENT @type:T @rid:");
  }

  /**
   * A table row starts with its row number and carries the RID of the record.
   */
  private static int countTableRecords(final String output) {
    int count = 0;
    for (final String line : output.split("\n"))
      if (line.matches("\\|\\s*\\d+\\s*\\|\\s*#\\d+:\\d+\\s*\\|.*"))
        count++;
    return count;
  }

  private static int countOccurrences(final String text, final String token) {
    int count = 0;
    for (int index = text.indexOf(token); index >= 0; index = text.indexOf(token, index + token.length()))
      count++;
    return count;
  }
}
