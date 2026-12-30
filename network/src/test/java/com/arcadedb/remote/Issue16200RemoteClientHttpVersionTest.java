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
package com.arcadedb.remote;

import com.arcadedb.remote.RemoteHttpComponentTest.TestableRemoteHttpComponent;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16200: on plain HTTP the client must not ask to upgrade the connection to HTTP/2, because the JDK client can lose its place in an
 * answer that arrives during the upgrade. Over TLS there is no upgrade, so HTTP/2 stays.
 */
class Issue16200RemoteClientHttpVersionTest {

  @Test
  @Timeout(60)
  void aPlainHttpRequestDoesNotAskForAnUpgrade() throws Exception {
    try (final ServerSocket listener = LoopbackStubListener.bind()) {
      final CompletableFuture<String> head = CompletableFuture.supplyAsync(() -> answerOne(listener));

      final TestableRemoteHttpComponent component = new TestableRemoteHttpComponent(LoopbackStubListener.HOST, listener.getLocalPort(),
          "root", "test");
      try {
        final HttpResponse<String> response = component.getHttpClient().send(
            HttpRequest.newBuilder(URI.create(component.getUrl("ready"))).build(), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.version()).isEqualTo(HttpClient.Version.HTTP_1_1);
      } finally {
        component.close();
      }
      assertThat(head.get().toLowerCase()).startsWith("get /api/v1/ready http/1.1").doesNotContain("upgrade").doesNotContain("h2c");
    }
  }

  @Test
  void theVersionDependsOnTheProtocol() {
    assertVersion("localhost", HttpClient.Version.HTTP_1_1);
    assertVersion("http://localhost", HttpClient.Version.HTTP_1_1);
    assertVersion("https://localhost", HttpClient.Version.HTTP_2);
  }

  private static void assertVersion(final String server, final HttpClient.Version expected) {
    final TestableRemoteHttpComponent component = new TestableRemoteHttpComponent(server, 2480, "root", "test");
    try {
      assertThat(component.getHttpClient().version()).as(server).isEqualTo(expected);
    } finally {
      component.close();
    }
  }

  /** Answers one request with an empty 200 and returns its head. */
  private static String answerOne(final ServerSocket listener) {
    try (final Socket socket = listener.accept()) {
      final InputStream in = socket.getInputStream();
      final ByteArrayOutputStream head = new ByteArrayOutputStream();
      for (int b = in.read(); b >= 0; b = in.read()) {
        head.write(b);
        if (head.toString(StandardCharsets.ISO_8859_1).endsWith("\r\n\r\n"))
          break;
      }
      socket.getOutputStream()
          .write("HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.ISO_8859_1));
      return head.toString(StandardCharsets.ISO_8859_1);
    } catch (final IOException e) {
      throw new IllegalStateException(e);
    }
  }
}
