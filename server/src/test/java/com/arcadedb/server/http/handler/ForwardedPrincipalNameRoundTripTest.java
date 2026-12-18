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
package com.arcadedb.server.http.handler;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.PeerRequest;
import com.arcadedb.server.security.ServerSecurity;
import com.arcadedb.server.security.UserNameCheck;
import com.arcadedb.server.security.UserNameCreationRoutesTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Every name a user can be created under can be named to a peer (issue #13941): the request {@link PeerRequest} builds for it is
 * sent to a real server, and the principal the server resolves is exactly that user. The names are the ones
 * {@link UserNameCreationRoutesTest} pins as accepted at creation, plus names outside ISO-8859-1 and outside the basic plane,
 * which a header cannot carry as they are written.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class ForwardedPrincipalNameRoundTripTest extends BaseGraphServerTest {

  private static final String     CLUSTER_TOKEN = "test-cluster-secret-token";
  private static final String     PASSWORD      = "TestPass123!";
  private static final HttpClient HTTP          = HttpClient.newHttpClient();

  /** Cyrillic, an inner no-break space, a character outside the basic plane, CJK, and an ASCII name that looks like an encoding. */
  private static final List<String> MORE_NAMES = List.of("Иван", "João Silva", "dev🚀ops",
      "ユーザー", "Wm_Dqw", "50%25");

  private final List<String> created = new ArrayList<>();

  @BeforeEach
  void setTheClusterTokenAndCreateTheUsers() {
    getServer(0).getConfiguration().setValue(GlobalConfiguration.HA_CLUSTER_TOKEN, CLUSTER_TOKEN);
    final ServerSecurity security = getServer(0).getSecurity();
    for (final String name : names()) {
      // The ordinary route, so a name the creation rule refuses cannot slip into the test
      security.createUser(new JSONObject().put("name", name).put("password", security.encodePassword(PASSWORD))
          .put("databases", new JSONObject().put("*", new JSONArray().put("admin"))));
      created.add(name);
    }
  }

  @AfterEach
  void clearTheClusterTokenAndDropTheUsers() {
    getServer(0).getConfiguration().setValue(GlobalConfiguration.HA_CLUSTER_TOKEN, "");
    for (final String name : created)
      getServer(0).getSecurity().dropUser(name);
    created.clear();
  }

  @Test
  void everyStorableNameIsResolvedByTheReceivingNodeAsThatUser() throws Exception {
    int plain = 0;
    int encoded = 0;

    for (final String name : names()) {
      assertThat(UserNameCheck.storedNameProblem(name)).as(name).isNull();

      final HttpRequest request = PeerRequest.newRequest(getServerHttpUrl(0, "/api/v1/databases"), false,
          ForwardedPrincipalNameRoundTripTest.class, "testing", CLUSTER_TOKEN, name).GET().build();
      if (request.headers().firstValue(PeerRequest.FORWARDED_USER_ENCODED_HEADER).isPresent())
        encoded++;
      else
        plain++;

      final HttpResponse<String> answer = HTTP.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
      assertThat(answer.statusCode()).as("%s: %s", name, answer.body()).isEqualTo(200);
      assertThat(new JSONObject(answer.body()).getString("user", null)).as("the principal resolved for " + name).isEqualTo(name);
    }

    assertThat(plain).as("the scan still reaches names PeerRequest writes as they are").isGreaterThan(0);
    assertThat(encoded).as("the scan still reaches names PeerRequest has to encode").isGreaterThan(0);
  }

  /** The encoded form names a user by the bytes it decodes to and by nothing else: a user that does not exist is not resolved. */
  @Test
  void anEncodedNameOfNoUserIsRefused() throws Exception {
    final HttpRequest request = PeerRequest.newRequest(getServerHttpUrl(0, "/api/v1/databases"), false,
        ForwardedPrincipalNameRoundTripTest.class, "testing", CLUSTER_TOKEN, "Zoë-nobody").GET().build();
    assertThat(request.headers().firstValue(PeerRequest.FORWARDED_USER_ENCODED_HEADER)).isPresent();

    final HttpResponse<String> answer = HTTP.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    assertThat(answer.statusCode()).isEqualTo(401);
    assertThat(answer.body()).contains("Unknown forwarded user");
  }

  /** A request naming its principal twice, or in a form that cannot be read, is refused: neither header is preferred or guessed at. */
  @Test
  void anAmbiguousOrUnreadablePrincipalIsRefused() throws Exception {
    final String zoe = Base64.getUrlEncoder().withoutPadding().encodeToString("Zoë".getBytes(StandardCharsets.UTF_8));

    assertThat(send("root", zoe).statusCode()).as("both headers").isEqualTo(401);
    assertThat(send(null, "not base64url!").body()).as("not Base64url").contains("Malformed forwarded user");
    assertThat(send(null, "not base64url!").statusCode()).as("not Base64url").isEqualTo(401);
    // 0xC3 alone is the first byte of a two-byte sequence: not UTF-8 text
    assertThat(send(null, Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[] { 'Z', (byte) 0xc3 })).statusCode())
        .as("not UTF-8").isEqualTo(401);
    // The control: the same hand-built request with the encoded header alone is accepted
    assertThat(send(null, zoe).statusCode()).as("the encoded header alone").isEqualTo(200);
  }

  /** The encoded header means nothing without the cluster token: a client cannot name a principal with it. */
  @Test
  void theEncodedHeaderIsIgnoredWithoutAValidClusterToken() throws Exception {
    final String root = Base64.getUrlEncoder().withoutPadding().encodeToString("root".getBytes(StandardCharsets.UTF_8));

    final HttpRequest anonymous = HttpRequest.newBuilder().uri(URI.create(getServerHttpUrl(0, "/api/v1/databases")))
        .header(PeerRequest.FORWARDED_USER_ENCODED_HEADER, root).GET().build();
    assertThat(HTTP.send(anonymous, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)).statusCode()).isEqualTo(401);

    final HttpRequest wrongToken = HttpRequest.newBuilder().uri(URI.create(getServerHttpUrl(0, "/api/v1/databases")))
        .header(PeerRequest.CLUSTER_TOKEN_HEADER, "wrong-token").header(PeerRequest.FORWARDED_USER_ENCODED_HEADER, root).GET().build();
    assertThat(HTTP.send(wrongToken, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)).statusCode()).isEqualTo(401);
  }

  private HttpResponse<String> send(final String plain, final String encoded) throws Exception {
    final HttpRequest.Builder builder = HttpRequest.newBuilder().uri(URI.create(getServerHttpUrl(0, "/api/v1/databases")))
        .header(PeerRequest.CLUSTER_TOKEN_HEADER, CLUSTER_TOKEN);
    if (plain != null)
      builder.header(PeerRequest.FORWARDED_USER_HEADER, plain);
    if (encoded != null)
      builder.header(PeerRequest.FORWARDED_USER_ENCODED_HEADER, encoded);
    return HTTP.send(builder.GET().build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
  }

  private static List<String> names() {
    final List<String> names = new ArrayList<>(UserNameCreationRoutesTest.ACCEPTED_NAMES);
    names.addAll(MORE_NAMES);
    return names;
  }
}
