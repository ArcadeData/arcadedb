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
package com.arcadedb.integration.importer;

import com.arcadedb.integration.restore.RestoreSettings;
import com.arcadedb.integration.restore.format.FullRestoreFormat;
import com.arcadedb.utility.FileUtils;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.SocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An import and a restore from a URL that the JVM is configured to reach through a proxy: refused while local networks are
 * blocked, fetched through the proxy when they are allowed.
 *
 * @author lvca
 */
class RemoteSourceProxyTest {
  private static final String URL = "http://data.example.invalid/archive.zip";

  private final List<String>  proxied           = new CopyOnWriteArrayList<>();
  private final File          databaseDirectory = new File("./target/databases/RemoteSourceProxyTest");
  private       HttpServer    proxy;
  private       ProxySelector previous;

  @BeforeEach
  void startProxy() throws IOException {
    proxy = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    proxy.createContext("/", exchange -> {
      proxied.add(exchange.getRequestURI().toString());
      exchange.sendResponseHeaders(200, 7);
      exchange.getResponseBody().write("content".getBytes(StandardCharsets.UTF_8));
      exchange.close();
    });
    proxy.start();

    previous = ProxySelector.getDefault();
    ProxySelector.setDefault(new ProxySelector() {
      @Override
      public List<Proxy> select(final URI uri) {
        return List.of(new Proxy(Proxy.Type.HTTP, proxy.getAddress()));
      }

      @Override
      public void connectFailed(final URI uri, final SocketAddress address, final IOException e) {
        // Nothing to remember
      }
    });
    FileUtils.deleteRecursively(databaseDirectory);
  }

  @AfterEach
  void stopProxy() {
    ProxySelector.setDefault(previous);
    proxy.stop(0);
    FileUtils.deleteRecursively(databaseDirectory);
  }

  @Test
  void importUsesTheProxyOnlyWhenLocalNetworksAreAllowed() throws Exception {
    assertThatThrownBy(() -> ImportSecurityValidator.openRemoteConnection(URL, true)).isInstanceOf(SecurityException.class)
        .hasMessageContaining("IMPORT DATABASE").hasMessageContaining("proxy");
    assertThat(proxied).isEmpty();

    final HttpURLConnection connection = ImportSecurityValidator.openRemoteConnection(URL, false);
    try (final InputStream in = connection.getInputStream()) {
      assertThat(new String(in.readAllBytes(), StandardCharsets.UTF_8)).isEqualTo("content");
    }
    assertThat(proxied).containsExactly(URL);
  }

  @Test
  void restoreUsesTheProxyOnlyWhenLocalUrlsAreAllowed() {
    assertThatThrownBy(() -> restore(false)).isInstanceOf(SecurityException.class).hasMessageContaining("RESTORE DATABASE")
        .hasMessageContaining("proxy");
    assertThat(proxied).isEmpty();

    // The content is fetched, and refused only because it is not an archive
    assertThatThrownBy(() -> restore(true)).isNotInstanceOf(SecurityException.class);
    assertThat(proxied).containsExactly(URL);
  }

  private void restore(final boolean allowLocalUrls) throws Exception {
    final RestoreSettings settings = new RestoreSettings();
    settings.format = "full";
    settings.inputFileURL = URL;
    settings.databaseDirectory = databaseDirectory.getPath();
    settings.allowLocalUrls = allowLocalUrls;
    new FullRestoreFormat(null, settings, new ConsoleLogger(0)).restoreDatabase();
  }
}
