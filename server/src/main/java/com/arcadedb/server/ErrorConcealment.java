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

import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.log.LogManager;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.logging.Level;

/**
 * The text a client is told for a failure the ENGINE raised, on the wire surfaces that word their own error frames: the
 * message itself, or, in production mode ({@link ArcadeDBServer#isProductionMode()}), the one placeholder every surface
 * uses, {@link ArcadeDBServer#CONCEALED_ERROR_MESSAGE}. The engine text of a duplicated key carries the customer's stored
 * key values, and an internal failure can carry file paths or URLs (issue #8749, after #7472, #7760 and #8931).
 * <p>
 * The structured part a client branches on - an error code, a Neo4j status, a RESP prefix, an exception class name -
 * is not text and stays. So does text the protocol layer writes itself about the request (a missing property, an
 * unknown action, a refused credential): it is bounded, carries no stored data, and is what the client needs to fix
 * the request. Only the engine's free text goes through here.
 * <p>
 * Concealing and logging are ONE decision: the placeholder tells the operator to check the server log, so a caller
 * that concealed without writing that entry would destroy the detail rather than move it. A failure the classifier
 * cannot attribute to the client is a server fault and is logged at {@code SEVERE} with its stack trace; anything else
 * (a duplicated key, a syntax error, a validation refusal) is routine and logged with its message alone, at the level
 * the caller picks.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class ErrorConcealment {
  private ErrorConcealment() {
  }

  /** Whether {@code server} conceals engine text: false with no server, as a surface running outside one is not in production. */
  public static boolean isConcealing(final ArcadeDBServer server) {
    return server != null && server.isProductionMode();
  }

  /**
   * {@link #clientMessage(boolean, Object, String, String, Throwable, Level)} logging a client-caused failure at
   * {@code INFO}, as the PostgreSQL wire protocol does.
   */
  public static String clientMessage(final boolean conceal, final Object requester, final String surface, final String message,
      final Throwable cause) {
    return clientMessage(conceal, requester, surface, message, cause, Level.INFO);
  }

  /**
   * The text the client is told for {@code cause}.
   *
   * @param conceal           whether the server runs in production mode
   * @param requester         the logging context
   * @param surface           the wire surface, prefixed to the log entry ("Bolt", "Redis", ...)
   * @param message           the text the client gets when nothing is concealed; a null or blank one is replaced by
   *                          {@link #describe} of {@code cause}, so a caller may pass the raw {@code getMessage()}
   * @param cause             the failure, which picks the log level
   * @param clientCausedLevel the level a failure the client caused is logged at: {@code FINE} on a path that reports one
   *                          entry per row of a bulk load, where conflicts are routine and plentiful
   */
  public static String clientMessage(final boolean conceal, final Object requester, final String surface, final String message,
      final Throwable cause, final Level clientCausedLevel) {
    return clientMessage(conceal, requester, surface, message, cause, clientCausedLevel, true);
  }

  /**
   * {@link #clientMessage(boolean, Object, String, String, Throwable, Level)} for a caller that reports many failures
   * of one request, one per row of a bulk load: with {@code traceServerFault} false a server fault is logged at
   * {@code clientCausedLevel} without its stack trace, the caller having logged one already, so a chunk whose every
   * row fails for the same server-side reason writes one trace and not one per row.
   */
  public static String clientMessage(final boolean conceal, final Object requester, final String surface, final String message,
      final Throwable cause, final Level clientCausedLevel, final boolean traceServerFault) {
    // A CALLER THAT PASSES THE RAW getMessage() OF A FAILURE WITH NONE HANDS THE CLIENT, AND THE LOG, THE WORD "null" (issue #10092)
    final String text = message != null && !message.isBlank() ? message : describe(cause);
    if (!conceal)
      return text;
    // THE TEXT CAN CARRY CLIENT DATA (A DUPLICATED KEY'S VALUES): ONE LINE, SO IT CANNOT FORGE ENTRIES IN A LINE-ORIENTED LOG
    final String logged = singleLine(text);
    if (traceServerFault && ErrorCategory.of(cause) == ErrorCategory.SERVER)
      LogManager.instance().log(requester, Level.SEVERE, "%s: %s (concealed from the client in production mode)", cause, surface,
          logged);
    else
      LogManager.instance().log(requester, clientCausedLevel, "%s: %s (concealed from the client in production mode)", null, surface,
          logged);
    return ArcadeDBServer.CONCEALED_ERROR_MESSAGE;
  }

  /**
   * What a surface tells a client about {@code cause} when it words nothing of its own: the failure's message, or, when it
   * has none (a {@code ConcurrentModificationException}, a no-arg {@code IllegalStateException}, an {@code EOFException}),
   * its simple class name. A message that reads {@code null} - or, in a JSON answer, is JSON null - names the failure less
   * well than its type does, and a strict client rejects the block that carries it (issue #10092). The rule the gRPC
   * surface already applied in three places, in one place beside {@link #clientMessage}.
   */
  public static String describe(final Throwable cause) {
    if (cause == null)
      return "unknown error";
    final String message = cause.getMessage();
    return message != null && !message.isBlank() ? message : cause.getClass().getSimpleName();
  }

  /**
   * An exception and its cause chain as a single line ({@code msg -> cause -> cause...}): the {@code detail} of an HTTP error
   * answer, and the text of a Bolt FAILURE (issue #11973), so both surfaces say the same thing about the same failure. Stops at a
   * cause already seen, compared by identity, so a cyclic chain ends and two distinct causes that are {@code equals} are both
   * written.
   */
  public static String detailChain(final Throwable e) {
    final StringBuilder buffer = new StringBuilder();
    buffer.append(e.getMessage() != null ? e.getMessage() : e.toString());

    final Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    visited.add(e);
    Throwable current = e.getCause();
    while (current != null && visited.add(current)) {
      buffer.append(" -> ");
      buffer.append(current.getMessage() != null ? current.getMessage() : current.getClass().getSimpleName());
      current = current.getCause();
    }
    return buffer.toString();
  }

  /**
   * The frame of the cause chain of {@code error} that says why it failed, which is what a surface words its answer from (Bolt
   * since issue #11973, gRPC since #14528), so they name the same reason for the same failure. A query engine wraps every failure
   * of a statement ("Error executing Cypher command: &lt;statement&gt;"), and the wrapper's message only repeats the statement. A
   * parsing failure is the innermost one of the chain, the analysis failure a wrapper of the analyzer hides (issue #11785); any
   * other is the frame its category is classified from ({@link ErrorCategory#classifiedCause}); one no rule classifies is
   * {@code error} itself, whose {@link #detailChain} carries its causes. Null for a null {@code error}.
   */
  public static Throwable reasonOf(final Throwable error) {
    if (error == null)
      return null;
    Throwable reason = ErrorCategory.of(error) == ErrorCategory.PARSING ? innermostParsingFailure(error) : null;
    if (reason == null)
      reason = ErrorCategory.classifiedCause(error);
    return reason != null ? reason : error;
  }

  /** The innermost {@link CommandParsingException} of the cause chain of {@code error}, or null when it has none. */
  public static CommandParsingException innermostParsingFailure(final Throwable error) {
    CommandParsingException innermost = null;
    final Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable current = error; current != null && visited.add(current); current = current.getCause())
      if (current instanceof CommandParsingException parsing)
        innermost = parsing;
    return innermost;
  }

  /**
   * {@code text} with every control character replaced by a space: the line breaks (CR, LF, NEL and the Unicode line
   * and paragraph separators) that would start a forged entry, and the others (the ESC of a terminal escape sequence,
   * NUL) that would rewrite what an operator's terminal shows. The same instance when it has none.
   */
  public static String singleLine(final String text) {
    if (text == null)
      return null;
    int i = 0;
    while (i < text.length() && !isControl(text.charAt(i)))
      ++i;
    if (i == text.length())
      return text;
    final char[] chars = text.toCharArray();
    for (; i < chars.length; i++)
      if (isControl(chars[i]))
        chars[i] = ' ';
    return new String(chars);
  }

  private static boolean isControl(final char c) {
    return Character.isISOControl(c) || c == ' ' || c == ' ';
  }

  /**
   * The text the client is told for a failure the caller has ALREADY logged with its detail, so nothing is logged twice:
   * the message, or the placeholder in production mode.
   */
  public static String loggedClientMessage(final boolean conceal, final String message) {
    return conceal ? ArcadeDBServer.CONCEALED_ERROR_MESSAGE : message;
  }
}
