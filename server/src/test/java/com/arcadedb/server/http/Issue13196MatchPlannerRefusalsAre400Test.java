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
package com.arcadedb.server.http;

import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.StaticBaseServerTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13196: a SQL MATCH that the planner refuses for a mistake of the statement answered HTTP 500, which the HTTP API
 * reference reserves for a failure of the server itself, as {@code CommandExecutionException}. The statement is what is wrong,
 * so the answer is 400 and the message that names the problem, as {@code MATCH ... ORDER BY @rid} is since #12425.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13196MatchPlannerRefusalsAre400Test extends BaseGraphServerTest {

  private static final String CANNOT_BE_EVALUATED = "MATCH conditions that cannot be evaluated";

  @Test
  void aNotWhoseFirstAliasIsNotInThePositivePatternAnswers400() throws Exception {
    createFixtures();

    assertRefused("MATCH {type: V13196, as: a}, NOT {as: z}.out(){as: b} RETURN a",
        "The first alias in a NOT expression has to be present in the positive pattern");
  }

  @Test
  void aNotWithAWhereOnItsInitialAliasAnswers400() throws Exception {
    createFixtures();

    assertRefused("MATCH {type: V13196, as: a}, NOT {as: a, where: (k = 'x')}.out(){as: b} RETURN a",
        "WHERE condition on the initial alias");
  }

  @Test
  void aNotWithAMultiHopStepAnswers400() throws Exception {
    createFixtures();

    assertRefused("MATCH {type: V13196, as: a}, NOT {as: a}.(outE('Link13196').inV()){as: b} RETURN a",
        "This kind of NOT expression is not supported (yet)");
  }

  @ParameterizedTest
  @ValueSource(strings = { "$elements", "$pathElements", "$patterns", "$paths" })
  void aGroupByOnTheRowsOfAReturnThatIsNotAProjectionAnswers400(final String returned) throws Exception {
    createFixtures();

    assertRefused("MATCH {type: V13196, as: a}.out(){as: b} RETURN " + returned + " GROUP BY a.k", "Cannot execute GROUP BY in MATCH query");
  }

  @Test
  void anAliasReadThroughMatchedThatNoNodeBindsAnswers400WithAMessageAndNoJavaClass() throws Exception {
    createFixtures();

    // b reads $matched.zz, an alias no node of the pattern binds: it answered a raw UnsupportedOperationException under "Internal error".
    // (A read of an alias bound later, $matched.c, stopped being a refusal when #13415 let a second root bind it)
    final Response response = assertRefused("MATCH {type: V13196, as: a, where: (k = 'x')}.out('Link13196'){as: b, "
        + "where: ($matched.a.k = 'x' AND $matched.zz.k = 'y')}.out(){as: c} RETURN a", CANNOT_BE_EVALUATED);

    assertThat(response.body).doesNotContain("UnsupportedOperationException");
  }

  @Test
  void aCircularDependencyAcrossSubPatternsAnswers400() throws Exception {
    createFixtures();

    assertRefused("MATCH {type: V13196, as: s, where: (k = $matched.f.k)}, {type: V13196, as: f, where: (k = $matched.s.k)} RETURN s",
        CANNOT_BE_EVALUATED);
  }

  @Test
  void anAliasTypedWithTwoUnrelatedTypesAnswers400() throws Exception {
    createFixtures();
    assertThat(command("sql", "CREATE DOCUMENT TYPE Doc13196").status).isEqualTo(200);

    assertRefused("MATCH {type: V13196, as: a}, {type: Doc13196, as: a} RETURN a", "are not in the same hierarchy");
  }

  @Test
  void anAliasGivenTwoRidsAnswers400() throws Exception {
    createFixtures();

    assertRefused("MATCH {rid: #1:0, as: a}, {rid: #1:1, as: a} RETURN a", "cannot be of both RIDs");
  }

  @Test
  void theStatementsTheRefusalsGuardAreStillAnswered() throws Exception {
    createFixtures();

    for (final String sql : new String[] { "MATCH {type: V13196, as: a}, NOT {as: a}.out(){as: b} RETURN a",
        "MATCH {type: V13196, as: a}.out(){as: b} RETURN a.k AS k GROUP BY a.k",
        "MATCH {type: V13196, as: a}, {type: V13196, as: b, where: ($matched.a.k = k)} RETURN a, b" }) {
      final Response response = command("sql", sql);
      assertThat(response.status).as(sql + " -> " + response.body).isEqualTo(200);
    }
  }

  private Response assertRefused(final String sql, final String message) throws Exception {
    final Response response = command("sql", sql);

    assertThat(response.status).as("a mistake of the statement is a client error: " + response.body).isEqualTo(400);
    assertThat(response.body).as("the answer names the problem").contains(message);
    assertThat(response.body).as("no failure of the server is reported").doesNotContain("Internal error");
    return response;
  }

  private void createFixtures() throws Exception {
    for (final String sql : new String[] { "CREATE VERTEX TYPE V13196", "CREATE PROPERTY V13196.k STRING",
        "CREATE EDGE TYPE Link13196", "INSERT INTO V13196 SET k = 'x'" })
      assertThat(command("sql", sql).status).as(sql).isEqualTo(200);
  }

  private Response command(final String language, final String command) throws Exception {
    final HttpURLConnection connection =
        (HttpURLConnection) new URI(getServerHttpUrl("/api/v1/command/" + getDatabaseName())).toURL().openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Content-Type", "application/json");
    final String credentials =
        Base64.getEncoder().encodeToString(("root:" + StaticBaseServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8));
    connection.setRequestProperty("Authorization", "Basic " + credentials);
    connection.setDoOutput(true);
    final byte[] payload = new JSONObject().put("language", language).put("command", command).toString().getBytes(StandardCharsets.UTF_8);
    try (final OutputStream out = connection.getOutputStream()) {
      out.write(payload);
    }
    try {
      final int status = connection.getResponseCode();
      final InputStream in = status >= 400 ? connection.getErrorStream() : connection.getInputStream();
      final String body = in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8);
      return new Response(status, body);
    } finally {
      connection.disconnect();
    }
  }

  private record Response(int status, String body) {
  }
}
