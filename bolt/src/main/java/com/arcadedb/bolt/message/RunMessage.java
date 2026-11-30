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
import java.util.Map;
import java.util.regex.Pattern;

/**
 * RUN message for executing Cypher queries.
 * Signature: 0x10
 * Fields: query (String), parameters (Map), extra (Map)
 */
public class RunMessage extends BoltMessage {
  private static final String   REDACTED          = "***";
  // The statements of user management are short; a longer one is not scanned, which bounds the regex work on client input
  private static final int      MAX_SECRET_STATEMENT_LENGTH = 4096;
  // CREATE/ALTER USER ... PASSWORD: the statement carries a secret, as a literal or as the value of a parameter
  private static final Pattern  PASSWORD_STATEMENT = Pattern.compile("(?is)\\b(?:create|alter)\\b.*?\\buser\\b.*?\\bpassword\\b");
  // every quoted string of a password statement: the password may follow PASSWORD, FROM or TO (ALTER CURRENT USER SET PASSWORD FROM 'old' TO
  // 'new') or sit anywhere a future form puts it, so a classified statement is logged with all of its literals redacted, not the one after a keyword
  private static final Pattern  STRING_LITERAL    = Pattern.compile("'(?:[^'\\\\]|\\\\.)*+'|\"(?:[^\"\\\\]|\\\\.)*+\"");
  private final String              query;
  private final Map<String, Object> extra;
  // Until the first getParameters() call of a parsed message these are the parameters as the request decoded them. A
  // message belongs to the connection thread that parsed it, so neither field needs synchronization
  private       Map<String, Object> parameters;
  private       boolean             converted;

  public RunMessage(final String query, final Map<String, Object> parameters, final Map<String, Object> extra) {
    this(query, parameters, extra, true);
  }

  private RunMessage(final String query, final Map<String, Object> parameters, final Map<String, Object> extra,
      final boolean converted) {
    super(RUN);
    this.query = query;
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
  static RunMessage decoded(final String query, final Map<String, Object> parameters, final Map<String, Object> extra) {
    return new RunMessage(query, parameters, extra, false);
  }

  public String getQuery() {
    return query;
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

  @Override
  public void writeTo(final PackStreamWriter writer) throws IOException {
    writer.writeStructureHeader(signature, 3);
    writer.writeString(query);
    writer.writeMap(getParameters());
    writer.writeMap(extra);
  }

  /**
   * The statement and its parameters as they may be written to a log: a statement that sets a user's password (the literal after
   * {@code PASSWORD}, and every parameter, since any of them may be the password) is logged without them. Like the credentials of a
   * HELLO (issue #6801), the password of {@code CREATE USER} / {@code ALTER USER} would otherwise reach the log of an operator who
   * turned {@code arcadedb.bolt.debug} on to troubleshoot (issue #13593).
   */
  public static String loggable(final String query, final Map<String, Object> parameters) {
    if (query == null)
      return "query='" + query + "', parameters=" + parameters;
    // A statement too long to scan that talks of a user and a password is not logged at all, neither its text nor its parameters: failing
    // open here would hand the password of a padded CREATE USER to the log
    if (query.length() > MAX_SECRET_STATEMENT_LENGTH)
      return mentions(query, "password") && mentions(query, "user") ?
          "query=<omitted: too long to be checked for a password>, parameters=<omitted>" :
          "query='" + query + "', parameters=" + parameters;
    if (!PASSWORD_STATEMENT.matcher(query).find())
      return "query='" + query + "', parameters=" + parameters;
    // A quote left over once the literals are replaced (an unterminated string) is text this cannot vouch for: nothing of the statement is logged
    final String redacted = STRING_LITERAL.matcher(query).replaceAll("'" + REDACTED + "'");
    if (redacted.replace("'" + REDACTED + "'", "").indexOf('\'') >= 0 || redacted.replace("'" + REDACTED + "'", "").indexOf('"') >= 0)
      return "query=<omitted: a password statement with a string the log cannot check>, parameters=<omitted>";
    return "query='" + redacted + "', parameters="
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
