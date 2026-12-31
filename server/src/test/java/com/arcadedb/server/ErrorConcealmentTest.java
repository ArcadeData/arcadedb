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
package com.arcadedb.server;

import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.SchemaException;
import org.junit.jupiter.api.Test;

import java.util.NoSuchElementException;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #8749: the shared decision of what a wire surface tells the client for an engine failure.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class ErrorConcealmentTest {
  @Test
  void productionConcealsAndDevelopmentKeepsTheText() {
    final DuplicatedKeyException e = new DuplicatedKeyException("User[email]", "[alice@example.com]", new RID(3, 7));
    assertThat(ErrorConcealment.clientMessage(true, this, "test", e.getMessage(), e)).isEqualTo(
        ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
    assertThat(ErrorConcealment.clientMessage(false, this, "test", e.getMessage(), e)).isEqualTo(e.getMessage());
    assertThat(ErrorConcealment.loggedClientMessage(true, "detail")).isEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
    assertThat(ErrorConcealment.loggedClientMessage(false, "detail")).isEqualTo("detail");
  }

  @Test
  void theLoggedTextIsOneLine() {
    // client data in a message must not be able to start a forged entry in a line-oriented log
    assertThat(ErrorConcealment.singleLine("key [a]\r\n2026-10-09 SEVERE forged\nnext\rlast")).isEqualTo(
        "key [a]  2026-10-09 SEVERE forged next last");
    // the other control characters too: a terminal escape sequence, NUL, NEL and the Unicode line separators
    assertThat(ErrorConcealment.singleLine("a\u001B[2Jb\u0000c\u0085d e f\tg")).isEqualTo("a [2Jb c d e f g");
    final String plain = "no line break";
    assertThat(ErrorConcealment.singleLine(plain)).isSameAs(plain);
    assertThat(ErrorConcealment.singleLine(null)).isNull();
  }

  /**
   * Issue #10092: a failure with no message was told to the client as the word {@code null} (or as a JSON null where the
   * text is a member). The failure's type names it better than that, and the rule lives here, beside
   * {@link ErrorConcealment#clientMessage}, so the next surface does not re-derive it.
   */
  @Test
  void aFailureWithoutMessageIsDescribedByItsType() {
    assertThat(ErrorConcealment.describe(new NoSuchElementException())).isEqualTo("NoSuchElementException");
    assertThat(ErrorConcealment.describe(new IllegalStateException(""))).isEqualTo("IllegalStateException");
    assertThat(ErrorConcealment.describe(new IllegalStateException("   "))).isEqualTo("IllegalStateException");
    assertThat(ErrorConcealment.describe(new IllegalStateException("a real message"))).isEqualTo("a real message");
    assertThat(ErrorConcealment.describe(null)).isEqualTo("unknown error");
  }

  @Test
  void clientMessageNeverHandsOutANullText() {
    final NoSuchElementException e = new NoSuchElementException();
    assertThat(ErrorConcealment.clientMessage(false, this, "test", null, e)).isEqualTo("NoSuchElementException");
    assertThat(ErrorConcealment.clientMessage(true, this, "test", null, e)).isEqualTo(ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
    assertThat(ErrorConcealment.clientMessage(false, this, "test", "kept", e, Level.INFO)).isEqualTo("kept");
    // A blank message names the failure no better than none does, and describe() already reads it that way
    assertThat(ErrorConcealment.clientMessage(false, this, "test", "", e)).isEqualTo("NoSuchElementException");
    assertThat(ErrorConcealment.clientMessage(false, this, "test", "  ", e)).isEqualTo("NoSuchElementException");
  }

  /**
   * Issue #14528: the frame a surface words its answer from is picked in one place, so Bolt and gRPC name the same reason: the
   * classified cause under a query engine's wrapper, the innermost parsing failure, or the failure itself when no rule classifies it.
   */
  @Test
  void theReasonIsTheClassifiedFrameNotItsWrapper() {
    final SchemaException schema = new SchemaException("Type 'Doc' is not a vertex type");
    assertThat(ErrorConcealment.reasonOf(new CommandExecutionException("Error executing Cypher command: CREATE (n:Doc)", schema)))
        .isSameAs(schema);

    final CommandSemanticException semantic = new CommandSemanticException("Variable `x` not defined");
    final CommandParsingException wrapper = new CommandParsingException("Error on parsing script: RETURN x",
        new CommandExecutionException("statement 1", semantic));
    assertThat(ErrorConcealment.innermostParsingFailure(wrapper)).isSameAs(semantic);
    assertThat(ErrorConcealment.reasonOf(wrapper)).isSameAs(semantic);
    assertThat(ErrorConcealment.innermostParsingFailure(schema)).isNull();

    final CommandExecutionException unclassified = new CommandExecutionException("Error executing Cypher command: RETURN 1",
        new IllegalStateException("boom"));
    assertThat(ErrorConcealment.reasonOf(unclassified)).isSameAs(unclassified);
    assertThat(ErrorConcealment.detailChain(ErrorConcealment.reasonOf(unclassified))).isEqualTo(
        "Error executing Cypher command: RETURN 1 -> boom");
    assertThat(ErrorConcealment.reasonOf(null)).isNull();
  }

  /**
   * Issue #15765: the refusal of the statement a surface handed the engine, at compilation, is answered in every mode; what the engine
   * did not mark as one is concealed in production whatever its class, as is the refusal of another statement.
   */
  @Test
  void theRefusalOfTheStatementOfTheRequestIsNotConcealed() {
    final String statement = "MATCH (n) RETURN m";
    final CommandSemanticException refusal = new CommandSemanticException("UndefinedVariable: Variable 'm' not defined");
    refusal.setCompiledStatement(statement);

    assertThat(ErrorConcealment.isCompileRefusal(refusal, statement)).isTrue();
    // under the wrapper an engine puts around a failure, and with the blanks a surface keeps around the text
    assertThat(ErrorConcealment.isCompileRefusal(new CommandExecutionException("Error executing Cypher command: " + statement, refusal),
        "\n  " + statement + " ")).isTrue();
  }

  @Test
  void aFailureTheEngineDidNotMarkIsConcealedWhateverItsClass() {
    final String statement = "RETURN point({x: 1, y: 2, crs: 'stored-secret', srid: 7203})";
    // the same class as a refusal, raised while the statement runs
    final CommandSemanticException runtime = new CommandSemanticException("point() 'crs' stored-secret and 'srid' 7203 do not match");

    assertThat(ErrorConcealment.isCompileRefusal(runtime, statement)).isFalse();
    assertThat(ErrorConcealment.isCompileRefusal(new SchemaException("Type 'Nope' not found"), statement)).isFalse();
    assertThat(ErrorConcealment.isCompileRefusal(null, statement)).isFalse();
  }

  @Test
  void theRefusalOfAnotherStatementIsConcealed() {
    final CommandParsingException nested = new CommandParsingException("Syntax error at input 'MATCH (stored-secret'");
    nested.setCompiledStatement("MATCH (stored-secret RETURN 1");

    assertThat(ErrorConcealment.isCompileRefusal(nested, "CALL apoc.cypher.run(n.q, {})")).isFalse();
    assertThat(ErrorConcealment.isCompileRefusal(nested, null)).isFalse();
  }

  /** A verdict that outranks the parse one, a conflict a driver retries say, keeps what rides in its chain concealed. */
  @Test
  void aRefusalUnderAHigherPriorityFailureStaysConcealed() {
    final String statement = "MATCH (n) RETURN m";
    final CommandSemanticException refusal = new CommandSemanticException("UndefinedVariable: Variable 'm' not defined");
    refusal.setCompiledStatement(statement);

    assertThat(ErrorConcealment.isCompileRefusal(new ConcurrentModificationException("page 7 changed", refusal), statement)).isFalse();
  }

  /** The text is worded from the innermost parsing failure: a marked wrapper over one the engine did not mark is no refusal. */
  @Test
  void aMarkedRefusalWrappingAnUnmarkedParsingFailureIsConcealed() {
    final String statement = "MATCH (n) RETURN m";
    final CommandSemanticException innerRuntime = new CommandSemanticException("point() 'crs' stored-secret do not match");
    final CommandParsingException outer = new CommandParsingException("Error on parsing: " + statement, innerRuntime);
    outer.setCompiledStatement(statement);

    assertThat(ErrorConcealment.isCompileRefusal(outer, statement)).isFalse();

    innerRuntime.setCompiledStatement(statement);
    assertThat(ErrorConcealment.isCompileRefusal(outer, statement)).isTrue();
  }
}
