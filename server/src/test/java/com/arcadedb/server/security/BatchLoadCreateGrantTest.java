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
package com.arcadedb.server.security;

import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A load through the batch endpoint is answered before its body is read when its user may create no vertex and no edge, so the
 * database stays free for the other loads whatever that client does with its upload.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class BatchLoadCreateGrantTest extends BaseGraphServerTest {
  private static final String READER = "batch-load-reader";
  private static final String WRITER = "batch-load-writer";
  private static final String PWD    = "batchloadpwd1";

  @BeforeEach
  void createUsers() {
    createUser(READER, new JSONObject().put("*", new JSONObject().put("access", new JSONArray().put("readRecord"))));
    createUser(WRITER, new JSONObject().put("*", new JSONObject().put("access", new JSONArray().put("readRecord")))
        .put(VERTEX1_TYPE_NAME, new JSONObject().put("access", new JSONArray().put("readRecord").put("createRecord"))));
  }

  @AfterEach
  void dropUsers() {
    final ServerSecurity security = getServer(0).getSecurity();
    for (final String user : new String[] { READER, WRITER }) {
      if (security.existsUser(user))
        security.dropUser(user);
      security.deleteGroup(getDatabaseName(), user);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = { "application/json", "application/x-ndjson" })
  void aUserWhoCreatesNoGraphRecordIsAnsweredWhileTheUploadIsOpen(final String accept) throws Exception {
    try (final Socket upload = openUpload(READER, accept)) {
      assertThat(statusOf(upload)).contains(" 403 ");
      assertThat(loadOneVertex(WRITER)).isEqualTo(200);
    }
    assertThat(loadOneVertex(READER)).isEqualTo(403);
  }

  /** Sends the head of a chunked request and none of its body. */
  private Socket openUpload(final String user, final String accept) throws IOException {
    final Socket socket = new Socket("127.0.0.1", getServerHttpPort());
    socket.setSoTimeout(10_000);
    final OutputStream out = socket.getOutputStream();
    out.write(("POST /api/v1/batch/" + getDatabaseName() + " HTTP/1.1\r\nHost: localhost\r\nAuthorization: " + basicAuth(user)
        + "\r\nContent-Type: application/x-ndjson\r\nAccept: " + accept + "\r\nTransfer-Encoding: chunked\r\n\r\n1\r\n\n\r\n").getBytes(
        StandardCharsets.US_ASCII));
    out.flush();
    return socket;
  }

  private static String statusOf(final Socket socket) throws IOException {
    return new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII)).readLine();
  }

  private int loadOneVertex(final String user) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) URI.create(getServerHttpUrl(0, "/api/v1/batch/" + getDatabaseName()))
        .toURL().openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization", basicAuth(user));
    connection.setRequestProperty("Content-Type", "application/x-ndjson");
    connection.setDoOutput(true);
    try {
      connection.getOutputStream()
          .write(("{\"@type\":\"vertex\",\"@class\":\"" + VERTEX1_TYPE_NAME + "\",\"id\":" + System.nanoTime() + "}\n").getBytes(
              StandardCharsets.UTF_8));
      return connection.getResponseCode();
    } finally {
      connection.disconnect();
    }
  }

  private void createUser(final String name, final JSONObject types) {
    final ServerSecurity security = getServer(0).getSecurity();
    security.saveGroup(getDatabaseName(), name, new JSONObject().put("access", new JSONArray()).put("types", types));
    if (security.existsUser(name))
      security.dropUser(name);
    security.createUser(new JSONObject().put("name", name).put("password", security.encodePassword(PWD))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put(name))));
  }

  private static String basicAuth(final String user) {
    return "Basic " + Base64.getEncoder().encodeToString((user + ":" + PWD).getBytes(StandardCharsets.UTF_8));
  }
}
