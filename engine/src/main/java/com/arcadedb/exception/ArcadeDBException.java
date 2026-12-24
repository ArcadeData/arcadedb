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
package com.arcadedb.exception;

public class ArcadeDBException extends RuntimeException {
  private String compiledStatement;

  public ArcadeDBException(final String message) {
    super(message);
  }

  public ArcadeDBException(final String message, final Throwable cause) {
    super(message, cause);
  }

  public ArcadeDBException(final Throwable cause) {
    super(cause);
  }

  /**
   * An exception that is control flow for the engine's own walks and never reaches a caller as a failure: it carries no stack trace,
   * which is most of what throwing it costs (filling it in was a quarter of the CPU of a scan over hidden records).
   */
  protected ArcadeDBException(final String message, final boolean writableStackTrace) {
    super(message, null, false, writableStackTrace);
  }

  /**
   * Records that this failure is the refusal of {@code statement} at COMPILATION: the statement did not parse, failed the
   * checks made before it runs (an undefined variable, a function or a procedure nothing answers), and nothing of it ran
   * (issue #15765). {@code statement} is the text exactly as the engine was given it by the caller.
   * <p>
   * What a refusal says is built from that text and the names of the functions and procedures the server has, never from
   * stored data, so a wire surface that conceals the engine's text in production mode may still answer it (the rule of
   * issue #8749: text worded about the request, which is what the caller needs to fix it). It may do so only when
   * {@link #isCompiledFrom} says the statement is the one the client sent: the engine also compiles statements it was
   * handed by a stored value (a procedure that runs a statement from a string), and the failure of those quotes data.
   * Marked where the engine compiles and nowhere else, so a failure raised while a statement RUNS (a type error, a value a
   * function refused) is never one, whatever its class: {@link CommandParsingException} and {@link UnknownFunctionException}
   * are also raised at run time, quoting what was read.
   * <p>
   * The first statement recorded stays: a refusal raised for a nested statement keeps naming it when it travels through the
   * compilation of the outer one.
   * <p>
   * Not thread-safe, on purpose: the engine marks a failure it has just created, on the thread that raised it, before the
   * rethrow. An exception that is cached or shared between threads must not be marked after it was published.
   */
  public void setCompiledStatement(final String statement) {
    if (compiledStatement == null)
      compiledStatement = statement;
  }

  /**
   * The statement whose compilation raised this failure, or null when it was not raised by the compilation of one, which is
   * every failure the engine did not mark ({@link #setCompiledStatement}).
   */
  public String getCompiledStatement() {
    return compiledStatement;
  }

  /**
   * Whether this failure refused the compilation of {@code statement}, the text as the engine was given it. The blanks around
   * either text do not count: a surface that keeps the text as the caller sent it and hands the engine the trimmed one is
   * asking about the same statement.
   */
  public boolean isCompiledFrom(final String statement) {
    return compiledStatement != null && statement != null && compiledStatement.trim().equals(statement.trim());
  }
}
