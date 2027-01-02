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

import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.http.ScriptedAuthSessionPeer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The answers a client gets, through a running server, for a session token another node issued: when this node has no
 * room to ask that node now, and when that node does not confirm a logout.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ClusterSessionTokenBusyAndLogoutTest extends BaseGraphServerTest {
  private static final String     PEER = "cluster-peer";
  private static final HttpClient HTTP = HttpClient.newHttpClient();

  private final ScriptedAuthSessionPeer peer = new ScriptedAuthSessionPeer();

  @BeforeEach
  void installHA() {
    getServer(0).setHA(peer);
  }

  @AfterEach
  void removeHA() {
    getServer(0).setHA(null);
  }

  @Test
  void aTokenThereIsNoRoomToVerifyIsAnsweredWithARetryAndNotAsInvalid() throws Exception {
    // As many as one client address can have in flight towards one issuer
    final int held = 4;
    final CountDownLatch asked = new CountDownLatch(held);
    final CountDownLatch answer = new CountDownLatch(1);
    peer.refuses();
    peer.whenAsked(() -> {
      asked.countDown();
      try {
        answer.await(60, TimeUnit.SECONDS);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    });

    final List<CompletableFuture<HttpResponse<String>>> first = new ArrayList<>();
    try {
      for (int i = 0; i < held; i++)
        first.add(HTTP.sendAsync(request("GET", "/api/v1/databases", token()), HttpResponse.BodyHandlers.ofString()));
      assertThat(asked.await(60, TimeUnit.SECONDS)).isTrue();

      final HttpResponse<String> busy = send("GET", "/api/v1/databases", token());

      assertThat(busy.statusCode()).isEqualTo(503);
      assertThat(busy.headers().firstValue("Retry-After")).isPresent();
    } finally {
      answer.countDown();
    }
    for (final CompletableFuture<HttpResponse<String>> response : first)
      assertThat(response.get(60, TimeUnit.SECONDS).statusCode()).isEqualTo(401);
  }

  @Test
  void aLogoutTheIssuerDoesNotConfirmIsAnsweredWithARetryThatCanSucceed() throws Exception {
    final String token = token();
    peer.vouchesFor("root").confirmsLogout(false);
    try {
      final HttpResponse<String> notDone = send("POST", "/api/v1/logout", token);

      assertThat(notDone.statusCode()).isEqualTo(503);
      assertThat(notDone.headers().firstValue("Retry-After")).isPresent();

      peer.confirmsLogout(true);
      assertThat(send("POST", "/api/v1/logout", token).statusCode()).isEqualTo(204);

      peer.refuses();
      assertThat(send("GET", "/api/v1/databases", token).statusCode()).isEqualTo(401);
    } finally {
      getServer(0).getHttpServer().getAuthSessionManager().removeSession(token);
    }
  }

  private HttpRequest request(final String method, final String path, final String token) {
    return HttpRequest.newBuilder().uri(URI.create(getServerHttpUrl(path)))
        .header("Authorization", "Bearer " + token)
        .method(method, HttpRequest.BodyPublishers.noBody()).build();
  }

  private HttpResponse<String> send(final String method, final String path, final String token) throws Exception {
    return HTTP.send(request(method, path, token), HttpResponse.BodyHandlers.ofString());
  }

  private static String token() {
    return "AU-" + PEER + "-" + UUID.randomUUID();
  }
}
