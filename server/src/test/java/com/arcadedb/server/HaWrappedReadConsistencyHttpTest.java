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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14419: the read consistency a request is served with once the HA wrapper is installed (the branch of the HTTP handler the
 * gate of the window before it must agree with). The wrapper used here is a proxy over the real database that is also a
 * {@link HAReplicatedDatabase} and records the read-consistency context the handler sets, so what is under test is how the handler
 * resolves the level and the bookmark, not the Raft wait behind them.
 * <p>
 * {@code arcadedb.ha.readConsistency} is a SCOPE.SERVER setting: {@code ALTER DATABASE} refuses it, and the configuration file and
 * {@code SET SERVER SETTING} write the configuration of the server, which the configuration of a database never inherits. The default
 * of a request that names no level is therefore read from the server, which falls back to the process-wide value (a system property
 * or an environment variable) and to the built-in default.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class HaWrappedReadConsistencyHttpTest extends BaseGraphServerTest {
  private static final String CONSISTENCY  = "X-ArcadeDB-Read-Consistency";
  private static final String READ_AFTER   = "X-ArcadeDB-Read-After";
  private static final String COMMIT_INDEX = "X-ArcadeDB-Commit-Index";

  /** The contexts the handler set on the wrapped database, as "LEVEL:bookmark" */
  private final List<String> contexts = new CopyOnWriteArrayList<>();

  private DatabaseInternal wrap(final LocalDatabase database) {
    return (DatabaseInternal) Proxy.newProxyInstance(getClass().getClassLoader(),
        new Class<?>[] { DatabaseInternal.class, HAReplicatedDatabase.class }, (proxy, method, args) -> {
          if (method.getDeclaringClass() == HAReplicatedDatabase.class) {
            switch (method.getName()) {
            case "setReadConsistencyContext":
              contexts.add(args[0] + ":" + args[1]);
              return null;
            case "isLeader":
              return false;
            case "getCommitIndexBookmark", "getLastAppliedIndex":
              return -1L;
            default:
              return method.isDefault() ? InvocationHandler.invokeDefault(proxy, method, args) : null;
            }
          }
          try {
            return method.invoke(database, args);
          } catch (final InvocationTargetException e) {
            throw e.getCause();
          }
        });
  }

  /** What the handler does with the database of a request once the HA plugin has wrapped it. */
  private void installTheHaWrapper() {
    getServer(0).setDatabaseWrapper(this::wrap);
    getServer(0).rewrapDatabases();
  }

  /** Puts the plain databases back: the wrapper unwraps whatever it finds down to the LocalDatabase. */
  @AfterEach
  void removeTheHaWrapper() {
    final ArcadeDBServer server = getServer(0);
    server.setDatabaseWrapper(db -> db);
    server.rewrapDatabases();
    server.setDatabaseWrapper(null);
    server.getConfiguration().setValue(GlobalConfiguration.HA_READ_CONSISTENCY, null);
    GlobalConfiguration.HA_READ_CONSISTENCY.reset();
  }

  private int query(final String... headers) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) URI.create(getServerHttpUrl(0, "/api/v1/query/" + getDatabaseName()))
        .toURL().openConnection();
    try {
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
      return connection.getResponseCode();
    } finally {
      connection.disconnect();
    }
  }

  @Test
  void theBuiltInDefaultIsReadYourWrites() throws Exception {
    installTheHaWrapper();

    assertThat(query()).isEqualTo(200);

    assertThat(contexts).containsExactly("READ_YOUR_WRITES:-1");
  }

  /** What a cluster configured for LINEARIZABLE gets from a request that carries no header. */
  @Test
  void theDefaultOfTheServerConfigurationIsApplied() throws Exception {
    getServer(0).getConfiguration().setValue(GlobalConfiguration.HA_READ_CONSISTENCY, "linearizable");
    installTheHaWrapper();

    assertThat(query()).isEqualTo(200);

    assertThat(contexts).containsExactly("LINEARIZABLE:-1");
  }

  /** A system property or an environment variable sets the process-wide value, which the configuration of the server falls back to. */
  @Test
  void theProcessWideDefaultIsApplied() throws Exception {
    GlobalConfiguration.HA_READ_CONSISTENCY.setValue("eventual");
    installTheHaWrapper();

    assertThat(query()).isEqualTo(200);

    assertThat(contexts).containsExactly("EVENTUAL:-1");
  }

  @Test
  void theHeaderOverridesTheDefault() throws Exception {
    getServer(0).getConfiguration().setValue(GlobalConfiguration.HA_READ_CONSISTENCY, "linearizable");
    installTheHaWrapper();

    assertThat(query(CONSISTENCY, "eventual")).isEqualTo(200);
    assertThat(query(CONSISTENCY, "Read_Your_Writes")).isEqualTo(200);

    assertThat(contexts).containsExactly("EVENTUAL:-1", "READ_YOUR_WRITES:-1");
  }

  /** A header value that names no level sets no context: the read is served as EVENTUAL, and not by the default. */
  @Test
  void aHeaderThatNamesNoLevelSetsNoContext() throws Exception {
    getServer(0).getConfiguration().setValue(GlobalConfiguration.HA_READ_CONSISTENCY, "linearizable");
    installTheHaWrapper();

    assertThat(query(CONSISTENCY, "strict")).isEqualTo(200);

    assertThat(contexts).isEmpty();
  }

  /** X-ArcadeDB-Read-After is the request-side bookmark; X-ArcadeDB-Commit-Index (the response echo) is only the legacy fallback. */
  @Test
  void theReadAfterHeaderPrecedesTheLegacyCommitIndexHeader() throws Exception {
    installTheHaWrapper();

    assertThat(query(CONSISTENCY, "read_your_writes", READ_AFTER, "7", COMMIT_INDEX, "9")).isEqualTo(200);
    assertThat(query(CONSISTENCY, "read_your_writes", COMMIT_INDEX, "9")).isEqualTo(200);

    assertThat(contexts).containsExactly("READ_YOUR_WRITES:7", "READ_YOUR_WRITES:9");
  }

  @Test
  void aMalformedBookmarkIsRefusedWith400() throws Exception {
    installTheHaWrapper();

    assertThat(query(CONSISTENCY, "read_your_writes", READ_AFTER, "not-a-number")).isEqualTo(400);

    assertThat(contexts).isEmpty();
  }
}
