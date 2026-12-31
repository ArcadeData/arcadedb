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

import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.net.HttpURLConnection;
import java.net.URI;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** The names of {@code list databases} (and {@code GET /api/v1/databases}) come sorted, not in the order of a hash table. */
class DatabaseListingOrderIT extends BaseGraphServerTest {
  private static final String[] NAMES = { "zeta", "alpha", "Mid", "beta", "omega", "gamma", "delta", "kappa", "sigma", "theta" };

  @Test
  void availableDatabaseNamesAreSorted() throws Exception {
    final ServerControlPlane controlPlane = new ServerControlPlane(getServer(0));
    try {
      for (final String name : NAMES)
        controlPlane.createDatabase(name);

      final List<String> listed = new ArrayList<>(getServer(0).getAvailableDatabaseNames());
      assertThat(listed).contains(NAMES).isSorted();

      // The endpoint the issue names answers the same order, so a client sees the same listing after every create and drop
      final List<String> overHttp = listOverHttp();
      assertThat(overHttp).contains(NAMES).isSorted();
      assertThat(overHttp).isEqualTo(listed);
    } finally {
      // Only what was created: dropping a database a failed create never made would throw and hide the failure that matters
      for (final String name : NAMES)
        if (getServer(0).existsDatabase(name))
          controlPlane.dropDatabase(name);
    }
  }

  private List<String> listOverHttp() throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI(getServerHttpUrl(0, "/api/v1/databases")).toURL().openConnection();
    connection.setRequestMethod("GET");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
    try {
      connection.connect();
      assertThat(connection.getResponseCode()).isEqualTo(200);
      final JSONArray result = new JSONObject(readResponse(connection)).getJSONArray("result");
      final List<String> names = new ArrayList<>(result.length());
      for (int i = 0; i < result.length(); i++)
        names.add(result.getString(i));
      return names;
    } finally {
      connection.disconnect();
    }
  }
}
