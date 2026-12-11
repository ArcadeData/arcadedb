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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * Shared by the tests of the read consistency of an HTTP request while the HA plugin has not wrapped the databases yet or has just
 * wrapped them (issue #14419): the request helpers, and the default read consistency ({@code arcadedb.ha.readConsistency}) the
 * tests set, which is put back as it was before the test, both in the configuration of the server and in the process-wide one: the
 * value and whether it had been set at all.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
abstract class BaseHaReadConsistencyHttpTest extends BaseGraphServerTest {
  protected static final String CONSISTENCY  = "X-ArcadeDB-Read-Consistency";
  protected static final String READ_AFTER   = "X-ArcadeDB-Read-After";
  protected static final String COMMIT_INDEX = "X-ArcadeDB-Commit-Index";

  private boolean processValueWasChanged;
  private String  processValue;
  private boolean serverValueWasSet;
  private String  serverValue;

  @BeforeEach
  void rememberTheDefaultReadConsistency() {
    final ContextConfiguration serverConfiguration = getServer(0).getConfiguration();
    processValueWasChanged = GlobalConfiguration.HA_READ_CONSISTENCY.isChanged();
    processValue = GlobalConfiguration.HA_READ_CONSISTENCY.getValueAsString();
    serverValueWasSet = serverConfiguration.hasValue(GlobalConfiguration.HA_READ_CONSISTENCY.getKey());
    serverValue = serverConfiguration.getValueAsString(GlobalConfiguration.HA_READ_CONSISTENCY);
  }

  /** Runs before the fixture stops the servers: it puts the setting back where it was, so no later test of the JVM sees ours. */
  @AfterEach
  void restoreTheDefaultReadConsistency() {
    // A null value removes it from the configuration of the server, which then falls back to the process-wide one
    getServer(0).getConfiguration().setValue(GlobalConfiguration.HA_READ_CONSISTENCY, serverValueWasSet ? serverValue : null);
    if (processValueWasChanged)
      GlobalConfiguration.HA_READ_CONSISTENCY.setValue(processValue);
    else
      GlobalConfiguration.HA_READ_CONSISTENCY.reset();
  }

  /** The status of the answer to a count query on the first server, with the given request headers (name, value, name, value...). */
  protected int query(final String... headers) throws Exception {
    final HttpURLConnection connection = send(headers);
    try {
      return connection.getResponseCode();
    } finally {
      connection.disconnect();
    }
  }

  /** The Retry-After header of the answer, null when it carries none. */
  protected String retryAfterOf(final String... headers) throws Exception {
    final HttpURLConnection connection = send(headers);
    try {
      return connection.getHeaderField("Retry-After");
    } finally {
      connection.disconnect();
    }
  }

  private HttpURLConnection send(final String... headers) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) URI.create(getServerHttpUrl(0, "/api/v1/query/" + getDatabaseName()))
        .toURL().openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)));
    connection.setRequestProperty("Content-Type", "application/json");
    for (int i = 0; i < headers.length; i += 2)
      connection.setRequestProperty(headers[i], headers[i + 1]);
    connection.setDoOutput(true);
    try (final OutputStream out = connection.getOutputStream()) {
      out.write(new JSONObject().put("language", "sql").put("command", "select count(*) as total from " + VERTEX1_TYPE_NAME)
          .toString().getBytes(StandardCharsets.UTF_8));
    }
    return connection;
  }
}
