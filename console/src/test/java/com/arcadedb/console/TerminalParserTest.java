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

import org.jline.reader.Parser.ParseContext;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the statement splitting done by the console before handing over the single commands to the engine.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class TerminalParserTest {
  private final TerminalParser parser = new TerminalParser();

  private List<String> split(final String line) {
    return parser.parse(line, 0, ParseContext.ACCEPT_LINE).words();
  }

  @Test
  void plainStatementsAreSplitOnSemicolon() {
    assertThat(split("SELECT 1; SELECT 2")).containsExactly("SELECT 1", " SELECT 2");
  }

  /**
   * A back-tick quotes an identifier in SQL and in Cypher: what is inside it is part of the name. The splitter used to know
   * only the two string delimiters, so a name holding a semicolon was cut in two, one holding an apostrophe swallowed the
   * statements that follow, and one holding a comment marker lost the rest of the line.
   */
  @Test
  void backTickQuotedIdentifierIsNotSplit() {
    assertThat(split("select `a;b` from T; select 1")).containsExactly("select `a;b` from T", " select 1");
    assertThat(split("select `it's` from T; select 2; select 3")).containsExactly("select `it's` from T", " select 2", " select 3");
    assertThat(split("select `a -- b` from T; select 2")).containsExactly("select `a -- b` from T", " select 2");
    assertThat(split("select `a /* b` from T; select 2")).containsExactly("select `a /* b` from T", " select 2");
    assertThat(split("select `a{b` from T; select 2")).containsExactly("select `a{b` from T", " select 2");
    // SQL escapes a back-tick in a quoted identifier with a backslash
    assertThat(split("select `a\\`;b` from T; select 2")).containsExactly("select `a\\`;b` from T", " select 2");
  }

  @Test
  void backTickQuotedNameIsNotSplitInCypher() {
    parser.setLanguage("cypher");
    assertThat(split("MATCH (n:`My;Label`) RETURN n; MATCH (m:`it's`) RETURN m"))
        .containsExactly("MATCH (n:`My;Label`) RETURN n", " MATCH (m:`it's`) RETURN m");
    // a doubled back-tick is a back-tick of the name
    assertThat(split("MATCH (n:`a``;b`) RETURN n; RETURN 1")).containsExactly("MATCH (n:`a``;b`) RETURN n", " RETURN 1");
    // a back-tick or an apostrophe inside a string is part of the string
    assertThat(split("RETURN 'a`b'; RETURN 2")).containsExactly("RETURN 'a`b'", " RETURN 2");
  }

  /**
   * A Cypher name has no backslash escape (`ESCAPED_SYMBOLIC_NAME` of `Cypher25Lexer.g4` only knows the doubled back-tick), so
   * a backslash right before the closing back-tick is the last character of the name and the back-tick closes it. Reading it
   * as an escape, as the SQL lexer does, left the name open and folded every following statement into this one.
   */
  @Test
  void backslashDoesNotEscapeTheClosingBackTickInCypher() {
    parser.setLanguage("cypher");
    assertThat(split("MATCH (n:`C:\\`) RETURN n; RETURN 1")).containsExactly("MATCH (n:`C:\\`) RETURN n", " RETURN 1");
    assertThat(split("MATCH (n:`a\\`) RETURN n; MATCH (m:`b\\`) RETURN m; RETURN 1"))
        .containsExactly("MATCH (n:`a\\`) RETURN n", " MATCH (m:`b\\`) RETURN m", " RETURN 1");
    // THE BACKSLASH STILL ESCAPES A QUOTE IN A CYPHER STRING
    assertThat(split("RETURN 'it\\'s;'; RETURN 1")).containsExactly("RETURN 'it\\'s;'", " RETURN 1");

    // BACK TO SQL, WHERE THE BACKSLASH ESCAPES THE BACK-TICK AGAIN
    parser.setLanguage("sql");
    assertThat(split("select `a\\`;b` from T; select 2")).containsExactly("select `a\\`;b` from T", " select 2");
  }

  @Test
  void semicolonInsideStringIsNotADelimiter() {
    assertThat(split("SELECT 'a;b'")).containsExactly("SELECT 'a;b'");
  }

  /**
   * Issue https://github.com/ArcadeData/arcadedb/issues/5457: a semicolon inside a line comment used to terminate the
   * statement, leaving the rest of the comment to be executed as a command.
   */
  @Test
  void semicolonInsideLineCommentIsNotADelimiter() {
    assertThat(split("SELECT 2  -- A comment with a semicolon ; errors here")).containsExactly("SELECT 2  ");
  }

  @Test
  void lineCommentEndsAtNewLine() {
    assertThat(split("SELECT 1 -- comment ; here\nSELECT 2")).containsExactly("SELECT 1 \nSELECT 2");
    assertThat(split("SELECT 1 -- comment ; here\n; SELECT 2")).containsExactly("SELECT 1 \n", " SELECT 2");
  }

  @Test
  void wholeLineCommentIsDropped() {
    assertThat(split("-- just a comment ; with a semicolon")).isEmpty();
  }

  @Test
  void semicolonInsideBlockCommentIsNotADelimiter() {
    assertThat(split("SELECT /* a ; comment */ 1")).containsExactly("SELECT  1");
    assertThat(split("SELECT 1 /* multi\nline ; comment */; SELECT 2")).containsExactly("SELECT 1 ", " SELECT 2");
  }

  @Test
  void bracesInsideCommentsDoNotAffectTheSplitting() {
    assertThat(split("SELECT 1 -- { unbalanced brace\n; SELECT 2")).containsExactly("SELECT 1 \n", " SELECT 2");
  }

  @Test
  void commentMarkersInsideStringsArePreserved() {
    assertThat(split("SELECT 'a -- b; c'")).containsExactly("SELECT 'a -- b; c'");
    assertThat(split("SELECT \"a /* b ; c */ d\"")).containsExactly("SELECT \"a /* b ; c */ d\"");
  }

  /**
   * The engine grammar reads a line comment as <code>'--' ' '</code>, so two dashes glued to an operand stay arithmetic.
   */
  @Test
  void doubleDashWithoutSpaceIsNotAComment() {
    assertThat(split("SELECT 1--2; SELECT 3")).containsExactly("SELECT 1--2", " SELECT 3");
  }

  @Test
  void singleDashIsNotAComment() {
    assertThat(split("SELECT 1 - 2; SELECT 3")).containsExactly("SELECT 1 - 2", " SELECT 3");
  }

  @Test
  void unterminatedBlockCommentSwallowsTheRest() {
    assertThat(split("SELECT 1; SELECT 2 /* unterminated ; comment")).containsExactly("SELECT 1", " SELECT 2 ");
  }

  @Test
  void divisionIsNotABlockComment() {
    assertThat(split("SELECT 4 / 2; SELECT 3")).containsExactly("SELECT 4 / 2", " SELECT 3");
  }

  @Test
  void doubleSlashIsNotACommentWithSql() {
    assertThat(split("SELECT 4 // 2; SELECT 3")).containsExactly("SELECT 4 // 2", " SELECT 3");
  }

  /**
   * With Cypher, Gremlin and Mongo the line comment is `//`, while `--` is a legal undirected relationship in a Cypher pattern.
   */
  @Test
  void lineCommentFollowsTheLanguage() {
    parser.setLanguage("cypher");

    assertThat(split("MATCH (a) -- (b) RETURN a; RETURN 1")).containsExactly("MATCH (a) -- (b) RETURN a", " RETURN 1");
    assertThat(split("MATCH (a) // a comment ; here\nRETURN a")).containsExactly("MATCH (a) \nRETURN a");
    assertThat(split("// only a comment ; here")).isEmpty();
    assertThat(split("MATCH (a) /* block ; comment */ RETURN a")).containsExactly("MATCH (a)  RETURN a");

    parser.setLanguage("sqlscript");
    assertThat(split("SELECT 1 -- a comment ; here")).containsExactly("SELECT 1 ");
  }

  @Test
  void jsonContentIsNotSplit() {
    assertThat(split("INSERT INTO doc CONTENT {\"a\": \"b;c\", \"d\": 1}")).containsExactly(
        "INSERT INTO doc CONTENT {\"a\": \"b;c\", \"d\": 1}");
  }

  /**
   * Issue https://github.com/ArcadeData/arcadedb/issues/6392: one closing brace too many used to drive the brace depth below
   * zero, and from there no semicolon could ever match the `depth == 0` test again, so every following command was appended to
   * the malformed one instead of being executed on its own.
   */
  @Test
  void unbalancedClosingBraceDoesNotDisableTheSeparator() {
    assertThat(split("INSERT INTO doc CONTENT {\"a\":{\"b\":1}}}; SELECT 1; SELECT 2")).containsExactly(
        "INSERT INTO doc CONTENT {\"a\":{\"b\":1}}}", " SELECT 1", " SELECT 2");
  }

  @Test
  void closingBraceWithNothingOpenIsJustText() {
    assertThat(split("SELECT 1 }; SELECT 2")).containsExactly("SELECT 1 }", " SELECT 2");
  }

  /**
   * Every stray brace used to dig the depth one level deeper, so the damage survived any number of well formed JSON objects
   * coming after it.
   */
  @Test
  void strayBracesDoNotAccumulate() {
    assertThat(split("} ; } ; SELECT 1")).containsExactly("} ", " } ", " SELECT 1");
    assertThat(split("SELECT 1 }; INSERT INTO doc CONTENT {\"a\": 1}; SELECT 2")).containsExactly("SELECT 1 }",
        " INSERT INTO doc CONTENT {\"a\": 1}", " SELECT 2");
  }

  @Test
  void unbalancedClosingBraceInsideAStringIsNotCounted() {
    assertThat(split("SELECT '}}}' ; SELECT 1")).containsExactly("SELECT '}}}' ", " SELECT 1");
  }

  /**
   * Issue https://github.com/ArcadeData/arcadedb/issues/6439: an unclosed '{' drives the brace depth to 1 and, since the
   * delimiter branch requires depth zero, no semicolon after it can separate anything for the rest of the text.
   */
  @Test
  void unbalancedOpeningBraceSwallowsFollowingCommands() {
    final String line = "INSERT INTO doc CONTENT {\"a\": 1 ; SELECT 1; SELECT 2";
    assertThat(split(line)).containsExactly(line);
    assertThat(parser.getUnbalancedBraceOffset()).isEqualTo(line.indexOf('{'));
  }

  @Test
  void balancedBracesReportNoUnbalancedOffset() {
    split("INSERT INTO doc CONTENT {\"a\": 1}; SELECT 1; SELECT 2");
    assertThat(parser.getUnbalancedBraceOffset()).isEqualTo(-1);
  }

  @Test
  void nestedUnbalancedBraceReportsTheOutermostOffset() {
    final String line = "INSERT INTO doc CONTENT {\"a\": {\"b\": 1} ; SELECT 1";
    split(line);
    assertThat(parser.getUnbalancedBraceOffset()).isEqualTo(line.indexOf('{'));
  }

  @Test
  void unbalancedBraceInsideAStringIsNotCounted() {
    split("SELECT '{' ; SELECT 1");
    assertThat(parser.getUnbalancedBraceOffset()).isEqualTo(-1);
  }

  /**
   * Issue https://github.com/ArcadeData/arcadedb/issues/6827: the parser used to consume one level of backslash escaping
   * from every word before handing it to the query engine, so `'C:\Users\bob'` arrived as `'C:Usersbob'` and was stored
   * that way - silently, with no warning and no error. The engine, not the console, owns string-literal escaping, so the
   * backslash has to reach it as typed.
   */
  @Test
  void aBackslashInsideAStringReachesTheEngineAsTyped() {
    assertThat(split("insert into Doc set winPath = 'C:\\Users\\bob'"))
        .containsExactly("insert into Doc set winPath = 'C:\\Users\\bob'");
  }

  /**
   * Not only inside string literals: `load` takes a file path, and a Windows one is nothing but backslashes.
   */
  @Test
  void aBackslashOutsideAStringIsKeptToo() {
    assertThat(split("load C:\\scripts\\init.sql")).containsExactly("load C:\\scripts\\init.sql");
  }

  /**
   * The escape character keeps doing its structural job: an escaped quote must not close the string, otherwise the rest
   * of the statement would be parsed as if it were outside one.
   */
  @Test
  void anEscapedQuoteStillDoesNotCloseTheStringAndKeepsItsBackslash() {
    assertThat(split("select from V where name = 'it\\'s'; select 1"))
        .containsExactly("select from V where name = 'it\\'s'", " select 1");
  }

  @Test
  void anEscapedSemicolonStillDoesNotSplitTheCommand() {
    assertThat(split("select 'a' \\; select 'b'")).containsExactly("select 'a' \\; select 'b'");
  }

  /**
   * A doubled backslash is a single escaped backslash: it used to collapse to one, which turned the literal
   * `'\\'` a user typed for a single backslash into an unterminated-looking oddity for the engine.
   */
  @Test
  void aDoubledBackslashIsNotCollapsed() {
    assertThat(split("insert into Doc set sep = '\\\\'")).containsExactly("insert into Doc set sep = '\\\\'");
  }

  @Test
  void aTrailingBackslashIsKept() {
    assertThat(split("select from V where p = 'a\\")).containsExactly("select from V where p = 'a\\");
  }

  /**
   * Issue https://github.com/ArcadeData/arcadedb/issues/8246: a map literal closed on a line that the statement continues
   * after used to end the command there, so `UPDATE ... SET x = {json}` ran with no WHERE and overwrote every record.
   */
  @Test
  void aMapLiteralFollowedByANewLineDoesNotEndTheStatement() {
    assertThat(split("UPDATE Doc SET data = {\"a\": 1}\n  WHERE id = 1;"))
        .containsExactly("UPDATE Doc SET data = {\"a\": 1}\n  WHERE id = 1");
  }

  @Test
  void aMultiLineContentObjectDoesNotEndTheStatement() {
    assertThat(split("INSERT INTO Doc CONTENT {\n  \"name\": \"x\"\n}\nRETURN @rid;"))
        .containsExactly("INSERT INTO Doc CONTENT {\n  \"name\": \"x\"\n}\nRETURN @rid");
  }

  @Test
  void aMultiLineMatchPatternDoesNotEndTheStatement() {
    assertThat(split("MATCH {type: Person, as: p}\n  .out('Knows'){as: f}\nRETURN p, f;"))
        .containsExactly("MATCH {type: Person, as: p}\n  .out('Knows'){as: f}\nRETURN p, f");
  }

  @Test
  void aCommitRetryElseBlockDoesNotEndTheStatement() {
    assertThat(split("COMMIT RETRY 3 ELSE {\n  INSERT INTO Log SET failed = true;\n}\nAND FAIL;"))
        .containsExactly("COMMIT RETRY 3 ELSE {\n  INSERT INTO Log SET failed = true;\n}\nAND FAIL");
  }

  @Test
  void aMapLiteralInsideAStatementStartingInsideTheSameTextDoesNotSplitIt() {
    assertThat(split("SELECT 1;\nUPDATE Doc SET data = {\"a\": 1}\nWHERE id = 1;"))
        .containsExactly("SELECT 1", "\nUPDATE Doc SET data = {\"a\": 1}\nWHERE id = 1");
  }

  /**
   * The shape the brace rule was written for keeps working: a SQL script block ends at its closing brace even with no
   * semicolon after it.
   */
  @Test
  void aScriptBlockStillEndsAtItsClosingBrace() {
    assertThat(split("if($x.size()>0){ \n  return true; \n} \nreturn false;"))
        .containsExactly("if($x.size()>0){ \n  return true; \n}", "return false");
    assertThat(split("LET x = SELECT 1;\nIF ($x.size() > 0) {\n  return true;\n}\nreturn false;"))
        .containsExactly("LET x = SELECT 1", "\nIF ($x.size() > 0) {\n  return true;\n}", "return false");
  }

  @Test
  void foreachAndWhileBlocksStillEndAtTheirClosingBrace() {
    assertThat(split("FOREACH ($i IN [1, 2]) {\n  INSERT INTO Doc SET id = $i;\n}\nSELECT 1;"))
        .containsExactly("FOREACH ($i IN [1, 2]) {\n  INSERT INTO Doc SET id = $i;\n}", "SELECT 1");
    assertThat(split("while ($i < 3) {\n  LET i = $i + 1;\n}\nSELECT 1;"))
        .containsExactly("while ($i < 3) {\n  LET i = $i + 1;\n}", "SELECT 1");
  }

  /**
   * The ELSE branch of an IF continues the same statement, so the brace closing the IF body must not split it off.
   */
  @Test
  void anIfBlockFollowedByElseOnTheNextLineIsOneStatement() {
    assertThat(split("if($a){\n  return 1;\n}\nelse {\n  return 2;\n}\nreturn 3;"))
        .containsExactly("if($a){\n  return 1;\n}\nelse {\n  return 2;\n}", "return 3");
  }

  /**
   * A map literal in the condition of a script block is not the block body.
   */
  @Test
  void aMapLiteralInTheConditionOfAnIfDoesNotEndIt() {
    assertThat(split("if ($x = {\"a\": 1}\n  ) {\n  return 1;\n}\nreturn 2;"))
        .containsExactly("if ($x = {\"a\": 1}\n  ) {\n  return 1;\n}", "return 2");
  }

  /**
   * Script blocks are SQL: with the other languages a closing brace never ends a command, so a Cypher `CALL { ... }`
   * subquery written over several lines stays one statement.
   */
  @Test
  void withCypherAClosingBraceNeverEndsTheStatement() {
    parser.setLanguage("cypher");
    assertThat(split("CALL {\n  MATCH (n) RETURN n\n}\nRETURN n;"))
        .containsExactly("CALL {\n  MATCH (n) RETURN n\n}\nRETURN n");
    assertThat(split("MATCH (n)\nSET n += {a: 1}\nRETURN n;"))
        .containsExactly("MATCH (n)\nSET n += {a: 1}\nRETURN n");
  }

  /**
   * A comment between the body of an IF and its ELSE must not hide the ELSE: the comment is dropped and the IF stays whole.
   */
  @Test
  void aCommentBetweenAnIfBodyAndItsElseDoesNotSplitThem() {
    assertThat(split("if($a){\n  return 1;\n}\n-- a comment\nelse {\n  return 2;\n}\nreturn 3;"))
        .containsExactly("if($a){\n  return 1;\n}\n\nelse {\n  return 2;\n}", "return 3");
    assertThat(split("if($a){\n  return 1;\n} /* a comment */\nelse {\n  return 2;\n}\nreturn 3;"))
        .containsExactly("if($a){\n  return 1;\n} \nelse {\n  return 2;\n}", "return 3");
  }

  @Test
  void nestedIfBlocksSplitOnlyAtTheOutermostClosingBrace() {
    assertThat(split("IF ($a) {\n  IF ($b) {\n    return 1;\n  }\n  else {\n    return 2;\n  }\n}\nELSE {\n  return 3;\n}\nreturn 4;"))
        .containsExactly("IF ($a) {\n  IF ($b) {\n    return 1;\n  }\n  else {\n    return 2;\n  }\n}\nELSE {\n  return 3;\n}", "return 4");
  }

  /**
   * Only an IF has an ELSE branch: a FOREACH or WHILE block still ends at its closing brace whatever follows it.
   */
  @Test
  void aForeachBlockIsNotJoinedToAFollowingElse() {
    assertThat(split("FOREACH ($i IN [1, 2]) {\n  INSERT INTO Doc SET id = $i;\n}\nELSE something;"))
        .containsExactly("FOREACH ($i IN [1, 2]) {\n  INSERT INTO Doc SET id = $i;\n}", "ELSE something");
  }

  /**
   * Issue <a href="https://github.com/ArcadeData/arcadedb/issues/14443">#14443</a>: {@code load} asks the scanner, line by
   * line, whether the lines read so far can end a statement, and parses them only then. The scanner must answer exactly what
   * parsing the whole text would, or a statement would run late (merged with the following ones) or be parsed for nothing.
   */
  @Test
  void theStatementEndScannerAgreesWithTheParser() {
    final String[] scripts = {
        "select 1;\nselect\n  2;\n\n-- a comment ; here\nselect 3; -- trailing ; comment\n",
        "/* a block comment\n   spanning ; lines */\ncreate document type Loaded;\n/* open\n*/ select 1;\n",
        "insert into Doc content {\n  \"a\": \"x;}\",\n  \"b\": {\n    \"c\": 1\n  }\n};\nselect 1;\n",
        "insert into T set s = 'it''s; \\' not over;\n  still';\nselect `a;b`, `c\\`;d` from T;\n",
        "update T set x = 1 }\n;\nselect 1; }\nselect 2;\n",
        "select 1--2;\nselect 3 --\n;\nselect 4 -- ;\n;\n",
        "select 1 \\;\n still;\nselect 'a\\\\';\n",
        "IF ($a) {\n  return 1;\n}\nELSE {\n  return 2;\n}\nselect 1;\nFOREACH ($i IN [1]) {\n  insert into T set i = $i;\n} /* c */\nselect 2;\n",
        "WHILE ($i < 3) {\n  let $i = $i + 1;\n}\n\n-- comment\nselect 3;\nIF ($a) { return 1; } select 4;\n",
        "insert into T set a = '\nselect 1;\n';\nselect \"x\n;\";\n",
    };
    for (final String script : scripts) {
      assertScannerAgreesWithParse(script, "sql");
      assertScannerAgreesWithParse(script, "cypher");
    }

    // AND ON TEXT WOVEN AT RANDOM OUT OF EVERY TOKEN THE TWO OF THEM TELL APART (FIXED SEED: A FAILURE IS REPRODUCIBLE)
    final String[] tokens = { "select 1", " ", ";", "'", "\"", "`", "\\", "{", "}", "--", "-- ", "-", "/*", "*/", "//", "/", "*", "\n",
        "\n", "IF ($a) ", "ELSE ", "FOREACH ($i IN [1]) ", "WHILE (x) ", "(", ")", "x", "\t" };
    final Random random = new Random(14443);
    for (int s = 0; s < 3_000; s++) {
      final StringBuilder script = new StringBuilder();
      final int length = 1 + random.nextInt(40);
      for (int t = 0; t < length; t++)
        script.append(tokens[random.nextInt(tokens.length)]);
      assertScannerAgreesWithParse(script.toString(), s % 2 == 0 ? "sql" : "cypher");
    }
  }

  private static void assertScannerAgreesWithParse(final String script, final String language) {
    final TerminalParser terminalParser = new TerminalParser();
    terminalParser.setLanguage(language);
    // LIKE load, WHICH EMPTIES THE BUFFER AT EVERY COMPLETE STATEMENT, AND ON THE WHOLE TEXT WITH NO RESET
    final TerminalParser.StatementEndScanner resetting = terminalParser.newStatementEndScanner();
    final TerminalParser.StatementEndScanner growing = terminalParser.newStatementEndScanner();
    final StringBuilder pending = new StringBuilder();
    final StringBuilder whole = new StringBuilder();
    for (final String line : script.split("\n", -1)) {
      pending.append(line).append('\n');
      whole.append(line).append('\n');

      final boolean complete = isComplete(terminalParser, pending);
      assertThat(resetting.mayEndStatement(pending)).as("%s: %s", language, pending).isEqualTo(complete);
      if (complete) {
        pending.setLength(0);
        resetting.reset();
      }

      assertThat(growing.mayEndStatement(whole)).as("%s: %s", language, whole).isEqualTo(isComplete(terminalParser, whole));
    }
  }

  /**
   * The verdict of {@code load} on a parsed buffer: complete unless a block comment or a brace is still open or the last word,
   * everything after the last delimiter, carries content.
   */
  private static boolean isComplete(final TerminalParser terminalParser, final CharSequence text) {
    final List<String> words = terminalParser.parse(text.toString(), 0).words();
    return !terminalParser.isBlockCommentOpen() && terminalParser.getUnbalancedBraceOffset() < 0 && (words.isEmpty() || words.getLast()
        .isBlank());
  }
}
