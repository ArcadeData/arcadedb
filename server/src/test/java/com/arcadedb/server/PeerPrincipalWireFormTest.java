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

import com.arcadedb.server.security.UserNameCheck;
import io.undertow.Undertow;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The principal names {@link PeerRequest} accepts are checked against a real HTTP listener: every name over a small alphabet that it
 * accepts is sent, and the principal the listener reads must be the name that was sent. The alphabet holds the space and the tab,
 * the characters at the edge of ISO-8859-1, one outside it and the ones that only look like whitespace.
 * <p>
 * Every name a user can be created under is accepted (issue #13941): the ones a header cannot carry as they are written travel
 * encoded, and the scan shows both that they are read back exactly and that, written as they are, they would not have been.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class PeerPrincipalWireFormTest {

  private static final char[] ALPHABET   = { 'a', ' ', '\t', '\u00e9', '\u00a0', '\u00ff', '\u0418' };
  private static final int    MAX_LENGTH = 4;

  private Undertow  listener;
  private String    listenerUrl;
  private HttpClient client;

  @BeforeEach
  void startListener() {
    // The receiving side answers with the principal it reads from the two headers, the way AbstractServerHttpHandler does, and
    // nothing else. Under /raw it answers with the value its parser read for the plain header, as it is
    listener = Undertow.builder().addHttpListener(0, "127.0.0.1").setHandler(exchange -> {
      final String plain = exchange.getRequestHeaders().getFirst(PeerRequest.FORWARDED_USER_HEADER);
      final String read = exchange.getRequestPath().startsWith("/raw") ?
          plain :
          PeerRequest.forwardedUserOf(plain, exchange.getRequestHeaders().getFirst(PeerRequest.FORWARDED_USER_ENCODED_HEADER));
      exchange.getResponseSender().send(read == null ? "<none>" : "[" + read + "]", StandardCharsets.UTF_8);
    }).build();
    listener.start();
    listenerUrl = "http://127.0.0.1:" + ((InetSocketAddress) listener.getListenerInfo().get(0).getAddress()).getPort() + "/";
    client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
  }

  @AfterEach
  void stopListener() {
    listener.stop();
  }

  @Test
  void everyPrincipalNameAcceptedIsReadByTheListenerAsSent() throws Exception {
    int writtenAsItIs = 0;
    int encoded = 0;
    int refused = 0;
    int readDifferently = 0;
    int cannotBeSent = 0;

    for (final String name : namesOver(ALPHABET, MAX_LENGTH)) {
      final HttpRequest request;
      try {
        request = PeerRequest.newRequest(listenerUrl, false, PeerPrincipalWireFormTest.class, "testing", "s3cr3t", name).GET().build();
      } catch (final IllegalArgumentException e) {
        // Refused: only a name no user can be created under
        assertThat(UserNameCheck.storedNameProblem(name)).as("the refused principal '%s'", PeerRequestTest.printable(name)).isNotNull();
        refused++;
        continue;
      }
      assertThat(UserNameCheck.storedNameProblem(name)).as("the accepted principal '%s'", PeerRequestTest.printable(name)).isNull();

      if (request.headers().firstValue(PeerRequest.FORWARDED_USER_ENCODED_HEADER).isPresent()) {
        encoded++;
        // Encoded: the scan has to reach names the listener would read differently, or that cannot be sent, written as they are
        final String raw = readByTheListener(name);
        if (raw == null)
          cannotBeSent++;
        else if (!raw.equals("[" + name + "]"))
          readDifferently++;
      } else
        writtenAsItIs++;

      final HttpResponse<String> answer = client.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
      assertThat(answer.body()).as("the principal '%s' as the listener read it", PeerRequestTest.printable(name)).isEqualTo("[" + name + "]");
    }

    assertThat(writtenAsItIs).as("the scan still reaches names PeerRequest writes as they are").isGreaterThan(MAX_LENGTH);
    assertThat(encoded).as("the scan still reaches names PeerRequest encodes").isGreaterThan(ALPHABET.length);
    assertThat(refused).as("the scan still reaches names PeerRequest refuses").isGreaterThan(0);
    assertThat(readDifferently).as("the scan still reaches encoded names the listener reads differently when written as they are")
        .isGreaterThan(0);
    assertThat(cannotBeSent).as("the scan still reaches encoded names the HTTP client cannot send written as they are")
        .isGreaterThan(0);
  }

  /** What a header with the name sent as is would come back as, or {@code null} when the JDK client itself cannot send it. */
  private String readByTheListener(final String name) throws Exception {
    final HttpRequest request;
    try {
      request = HttpRequest.newBuilder().uri(URI.create(listenerUrl + "raw")).header(PeerRequest.FORWARDED_USER_HEADER, name).GET().build();
    } catch (final IllegalArgumentException cannotBeSent) {
      return null;
    }
    return client.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)).body();
  }

  private static List<String> namesOver(final char[] alphabet, final int maxLength) {
    final List<String> names = new ArrayList<>();
    List<String> previous = List.of("");
    for (int length = 1; length <= maxLength; length++) {
      final List<String> current = new ArrayList<>(previous.size() * alphabet.length);
      for (final String prefix : previous)
        for (final char c : alphabet)
          current.add(prefix + c);
      names.addAll(current);
      previous = current;
    }
    return names;
  }
}
