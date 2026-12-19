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
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code set server setting arcadedb.server.httpBodyContentMaxSize}: the limit is re-read on every request and applies to the
 * body of the administrative commands as well, so a value smaller than the command that would put it back locks the HTTP API
 * until the server restarts. Such a value is refused before it is stored.
 */
class ServerSettingBodyLimitIT extends BaseGraphServerTest {
  private static final String KEY = GlobalConfiguration.SERVER_HTTP_BODY_CONTENT_MAX_SIZE.getKey();

  /** The smallest positive limit the server accepts: room for the command that sets a limit back. */
  private static final long SMALLEST_LIMIT = ArcadeDBServer.MIN_HTTP_BODY_CONTENT_MAX_SIZE;

  @Test
  void aLimitTooSmallToTakeTheCommandThatSetsItBackIsRefusedAndNotStored() throws Exception {
    final long before = limit();
    try {
      final HttpResponse<String> response = executeServerCommand("set server setting " + KEY + " 1");

      assertThat(response.statusCode()).isEqualTo(400);
      assertThat(response.body()).contains(KEY);
      assertThat(limit()).as("a refused value is not stored").isEqualTo(before);
      assertThat(executeServerCommand("list databases").statusCode())
          .as("the server still takes administrative commands").isEqualTo(200);
    } finally {
      // Written straight into the configuration: with the defect the HTTP API is the thing that no longer answers
      getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_HTTP_BODY_CONTENT_MAX_SIZE, before);
    }
  }

  /**
   * Production mode conceals {@code detail}, where the refusal used to live: the operator was told "Cannot execute command"
   * and neither the setting nor the smallest accepted value. The refusal is the label, which is never concealed.
   */
  @Test
  void theRefusalNamesTheSettingAndTheSmallestLimitInProductionMode() throws Exception {
    final ContextConfiguration configuration = getServer(0).getConfiguration();
    final long before = limit();
    final boolean hadMode = configuration.hasValue(GlobalConfiguration.SERVER_MODE.getKey());
    final Object previousMode = configuration.getValue(GlobalConfiguration.SERVER_MODE);
    try {
      configuration.setValue(GlobalConfiguration.SERVER_MODE, "production");

      final HttpResponse<String> response = executeServerCommand("set server setting " + KEY + " 1");

      assertThat(response.statusCode()).isEqualTo(400);
      final JSONObject body = new JSONObject(response.body());
      assertThat(body.getString("error")).contains(KEY).contains(String.valueOf(SMALLEST_LIMIT));
      assertThat(limit()).as("a refused value is not stored").isEqualTo(before);
    } finally {
      configuration.setValue(GlobalConfiguration.SERVER_MODE.getKey(), hadMode ? previousMode : null);
      configuration.setValue(GlobalConfiguration.SERVER_HTTP_BODY_CONTENT_MAX_SIZE, before);
    }
  }

  @Test
  void theLimitJustBelowTheSmallestAcceptedOneIsRefused() throws Exception {
    final long before = limit();
    try {
      assertThat(executeServerCommand("set server setting " + KEY + " " + (SMALLEST_LIMIT - 1)).statusCode()).isEqualTo(400);
      assertThat(limit()).as("a refused value is not stored").isEqualTo(before);
    } finally {
      getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_HTTP_BODY_CONTENT_MAX_SIZE, before);
    }
  }

  @Test
  void theSmallestAcceptedLimitStillTakesTheCommandThatSetsItBack() throws Exception {
    final long before = limit();
    try {
      assertThat(executeServerCommand("set server setting " + KEY + " " + SMALLEST_LIMIT).statusCode())
          .isEqualTo(200);
      assertThat(limit()).isEqualTo(SMALLEST_LIMIT);

      assertThat(executeServerCommand("set server setting " + KEY + " " + before).statusCode()).isEqualTo(200);
      assertThat(limit()).isEqualTo(before);
    } finally {
      getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_HTTP_BODY_CONTENT_MAX_SIZE, before);
    }
  }

  @Test
  void zeroAndNegativeStillMeanNoLimit() throws Exception {
    final long before = limit();
    try {
      assertThat(executeServerCommand("set server setting " + KEY + " 0").statusCode()).isEqualTo(200);
      assertThat(limit()).isZero();

      assertThat(executeServerCommand("set server setting " + KEY + " -1").statusCode()).isEqualTo(200);
      assertThat(limit()).isEqualTo(-1L);
    } finally {
      getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_HTTP_BODY_CONTENT_MAX_SIZE, before);
    }
  }

  private long limit() {
    return getServer(0).getConfiguration().getValueAsLong(GlobalConfiguration.SERVER_HTTP_BODY_CONTENT_MAX_SIZE);
  }

  private HttpResponse<String> executeServerCommand(final String command) throws Exception {
    final HttpRequest request = HttpRequest.newBuilder()
        .uri(new URI(getServerHttpUrl("/api/v1/server")))
        .POST(HttpRequest.BodyPublishers.ofString(new JSONObject().put("command", command).toString()))
        .setHeader("Authorization",
            "Basic " + Base64.getEncoder().encodeToString(("root:" + BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .build();
    try (final HttpClient client = HttpClient.newHttpClient()) {
      return client.send(request, HttpResponse.BodyHandlers.ofString());
    }
  }
}
