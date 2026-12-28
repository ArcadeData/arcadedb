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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.SocketAddress;
import java.net.URI;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A restore from a URL that the JVM is configured to reach through a proxy is refused before anything is changed for it.
 *
 * @author lvca
 */
class RestoreSourceProxyIT extends BaseGraphServerTest {
  private static final String HOST = "data.example.invalid";
  private static final String URL  = "http://" + HOST + "/archive.zip";

  private ProxySelector previous;

  @BeforeEach
  void selectProxy() {
    previous = ProxySelector.getDefault();
    ProxySelector.setDefault(new ProxySelector() {
      @Override
      public List<Proxy> select(final URI uri) {
        // Never dialled: the restore is refused first
        return List.of(HOST.equals(uri.getHost()) ?
            new Proxy(Proxy.Type.HTTP, InetSocketAddress.createUnresolved("proxy.example.invalid", 3128)) :
            Proxy.NO_PROXY);
      }

      @Override
      public void connectFailed(final URI uri, final SocketAddress address, final IOException e) {
        // Nothing to remember
      }
    });
  }

  @AfterEach
  void restoreProxySelector() {
    ProxySelector.setDefault(previous);
  }

  @Test
  void aRefusedStartupRestoreKeepsTheExistingDatabase() {
    final ArcadeDBServer server = getServer(0);
    final String name = getDatabaseName();
    final long vertices = server.getDatabaseForOperator(name).countType(VERTEX1_TYPE_NAME, true);
    assertThat(vertices).isPositive();

    assertThatThrownBy(() -> server.restoreDatabaseFromStartupCommand(name, URL,
        new File(server.getDatabaseForOperator(name).getDatabasePath()).getPath())).isInstanceOf(SecurityException.class)
        .hasMessageContaining("proxy");

    assertThat(server.existsDatabase(name)).isTrue();
    assertThat(server.getDatabaseForOperator(name).countType(VERTEX1_TYPE_NAME, true)).isEqualTo(vertices);
  }

  @Test
  void theUrlOfARestoreCommandIsRefusedBeforeItStarts() {
    assertThatThrownBy(() -> new ServerControlPlane(getServer(0)).validateClientRestoreImportUrl(URL)).isInstanceOf(
        ServerControlPlane.RestoreImportUrlNotAllowedException.class).hasMessageContaining("proxy");
  }
}
