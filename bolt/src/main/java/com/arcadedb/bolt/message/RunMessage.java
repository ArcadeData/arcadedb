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
package com.arcadedb.bolt.message;

import com.arcadedb.bolt.packstream.PackStreamWriter;
import com.arcadedb.bolt.structure.BoltStructureMapper;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * RUN message for executing Cypher queries.
 * Signature: 0x10
 * Fields: query (String), parameters (Map), extra (Map)
 */
public class RunMessage extends BoltMessage {
  private static final String   REDACTED          = "***";
  // The statements of user management are short; a longer one is classified by a plain scan for the words, which bounds the regex work on client input
  private static final int      MAX_SECRET_STATEMENT_LENGTH = 4096;
  // CREATE/ALTER USER ... PASSWORD: the statement carries a secret, as a literal or as the value of a parameter
  private static final Pattern  PASSWORD_STATEMENT = Pattern.compile("(?is)\\b(?:create|alter)\\b.*?\\buser\\b.*?\\bpassword\\b");
  private final String              query;
  private final String              statementType;
  private final Map<String, Object> extra;
  // Until the first getParameters() call of a parsed message these are the parameters as the request decoded them. A
  // message belongs to the connection thread that parsed it, so neither field needs synchronization
  private       Map<String, Object> parameters;
  private       boolean             converted;

  public RunMessage(final String query, final Map<String, Object> parameters, final Map<String, Object> extra) {
    this(query, query != null ? "STRING" : "NONE", parameters, extra, true);
  }

  private RunMessage(final String query, final String statementType, final Map<String, Object> parameters,
      final Map<String, Object> extra, final boolean converted) {
    super(RUN);
    this.query = query;
    this.statementType = statementType;
    this.parameters = parameters != null ? parameters : Map.of();
    this.extra = extra != null ? extra : Map.of();
    this.converted = converted || this.parameters.isEmpty();
  }

  /**
   * A RUN as {@link BoltMessage#parse} builds it, from the fields exactly as they were decoded: the parameters are turned
   * into the values the engine binds (temporals, durations, points) by the first {@link #getParameters()}, which only a
   * handler of a request the connection's state accepts calls. A request is parsed before its state is checked, so the
   * conversion, which costs as much as the parameters are large, is not paid for a request that is refused.
   */
  static RunMessage decoded(final Object statement, final Map<String, Object> parameters, final Map<String, Object> extra) {
    return new RunMessage(statement instanceof String text ? text : null, typeNameOf(statement), parameters, extra, false);
  }

  /** The statement to run, or null when the request carries none or carries a value that is not a string (issue #13826). */
  public String getQuery() {
    return query;
  }

  /**
   * The PackStream type of the statement field as it was decoded: {@code STRING} for a statement {@link #getQuery()} returns,
   * {@code NONE} when the field is absent or null, otherwise the type the client sent in its place (INTEGER, MAP, ...), so a refusal
   * can name it as Neo4j does.
   */
  public String getStatementType() {
    return statementType;
  }

  @SuppressWarnings("unchecked")
  public Map<String, Object> getParameters() {
    if (!converted) {
      parameters = (Map<String, Object>) BoltStructureMapper.fromPackStreamValue(parameters);
      converted = true;
    }
    return parameters;
  }

  public Map<String, Object> getExtra() {
    return extra;
  }

  public String getDatabase() {
    return (String) extra.get("db");
  }

  /** The {@code imp_user} of the extra map, the user the request names to run as, exactly as it was decoded: null when absent. */
  public Object getImpUser() {
    return extra.get("imp_user");
  }

  /** The PackStream type name of a decoded value, as Neo4j names it in an "Expected STRING but got ..." refusal. */
  private static String typeNameOf(final Object value) {
    return switch (value) {
      case null -> "NONE";
      case String ignored -> "STRING";
      case Boolean ignored -> "BOOLEAN";
      case Long ignored -> "INTEGER";
      case Double ignored -> "FLOAT";
      case byte[] ignored -> "BYTES";
      case List<?> ignored -> "LIST";
      case Map<?, ?> ignored -> "MAP";
      default -> "STRUCTURE";
    };
  }

  @Override
  public void writeTo(final PackStreamWriter writer) throws IOException {
    writer.writeStructureHeader(signature, 3);
    writer.writeString(query);
    writer.writeMap(getParameters());
    writer.writeMap(extra);
  }

  /**
   * The statement and its parameters as they may be written to a log. A statement that sets a user's password ({@code CREATE USER} /
   * {@code ALTER USER} ... {@code PASSWORD}, or one too long to be classified that talks of the three) is logged as
   * {@code <password statement omitted>} with the names of its parameters and none of their values: no redaction is attempted on its text,
   * because a pattern cannot tell a string literal from a quote in a comment or in a backquoted name ({@code CREATE USER `a'` SET PASSWORD
   * 'secret' SET HOME DATABASE `'b`}), and every such bypass writes the password to the log. Like the credentials of a HELLO (issue #6801),
   * the password would otherwise reach the log of an operator who turned {@code arcadedb.bolt.debug} on to troubleshoot (issue #13593).
   */
  public static String loggable(final String query, final Map<String, Object> parameters) {
    if (query == null)
      return "query='" + query + "', parameters=" + parameters;
    final boolean classified = query.length() > MAX_SECRET_STATEMENT_LENGTH ?
        mentions(query, "password") && mentions(query, "user") && (mentions(query, "create") || mentions(query, "alter")) :
        PASSWORD_STATEMENT.matcher(query).find();
    if (!classified)
      return "query='" + query + "', parameters=" + parameters;
    return "query=<password statement omitted>, parameters="
        + (parameters == null || parameters.isEmpty() ? parameters : "{" + String.join(", ", parameters.keySet()) + ": " + REDACTED + "}");
  }

  private static boolean mentions(final String text, final String word) {
    final int last = text.length() - word.length();
    for (int i = 0; i <= last; i++)
      if (text.regionMatches(true, i, word, 0, word.length()))
        return true;
    return false;
  }

  @Override
  public String toString() {
    return "RUN{" + loggable(query, parameters) + ", extra=" + extra + "}";
  }
}
