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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.integration.restore.Restore;
import com.arcadedb.utility.FileUtils;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * The messages of a failed import or restore, causes included, name the source without its user information and query string.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class RemoteSourceUrlInMessagesTest {

  private static final String DATABASE_PATH = "target/databases/test-import-url-in-messages";

  private HttpServer origin;
  private String     address;
  private Object     previousBlocking;

  @BeforeEach
  void startOrigin() throws IOException {
    previousBlocking = GlobalConfiguration.SERVER_SECURITY_IMPORT_BLOCK_LOCAL_NETWORKS.getValue();
    GlobalConfiguration.SERVER_SECURITY_IMPORT_BLOCK_LOCAL_NETWORKS.setValue(false);
    origin = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    origin.createContext("/empty", exchange -> {
      exchange.sendResponseHeaders(200, -1);
      exchange.close();
    });
    origin.createContext("/truncated", exchange -> {
      final byte[] body = "not a finished archive".getBytes(StandardCharsets.UTF_8);
      exchange.sendResponseHeaders(200, body.length);
      exchange.getResponseBody().write(body);
      exchange.close();
    });
    origin.start();
    address = "127.0.0.1:" + origin.getAddress().getPort();
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
  }

  @AfterEach
  void stopOrigin() {
    origin.stop(0);
    GlobalConfiguration.SERVER_SECURITY_IMPORT_BLOCK_LOCAL_NETWORKS.setValue(previousBlocking);
    final DatabaseFactory factory = new DatabaseFactory(DATABASE_PATH);
    if (factory.exists())
      factory.open().drop();
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
  }

  @Test
  void importOfAnEmptySource() {
    assertMasked(catchThrowable(() -> new Importer(new String[] { "-url", url("/empty"), "-database", DATABASE_PATH,
        "-documentType", "Doc", "-forceDatabaseCreate", "true" }).setAllowLocalUrls(true).load()), "/empty");
  }

  @Test
  void restoreOfAMissingArchive() {
    assertMasked(catchThrowable(
        () -> new Restore(url("/missing.zip"), DATABASE_PATH).setAllowLocalUrls(true).restoreDatabase()), "/missing.zip");
  }

  @Test
  void restoreOfAnUnfinishedArchive() {
    assertMasked(catchThrowable(
            () -> new Restore(url("/truncated.zip"), DATABASE_PATH).setAllowLocalUrls(true).restoreDatabase()),
        "/truncated.zip");
  }

  @Test
  void importOfAUrlThatCannotBeParsed() {
    assertMasked(catchThrowable(() -> new Importer(new String[] { "-url", url("/x") + "%ZZ", "-database", DATABASE_PATH,
        "-documentType", "Doc", "-forceDatabaseCreate", "true" }).setAllowLocalUrls(true).load()), "/x");
  }

  @Test
  void importOfAUrlWhosePortCannotBeRead() {
    final Throwable failure = catchThrowable(() -> new Importer(
        new String[] { "-url", "http://jay:hunter2/secret@" + address + "/x?sig=k3yOfTheSource", "-database", DATABASE_PATH,
            "-documentType", "Doc", "-forceDatabaseCreate", "true" }).setAllowLocalUrls(true).load());
    assertMasked(failure, "/x");
    final StringWriter trace = new StringWriter();
    failure.printStackTrace(new PrintWriter(trace));
    assertThat(trace.toString()).doesNotContain("hunter2");
  }

  private String url(final String path) {
    return "http://jay:hunter2secret@" + address + path + "?sig=k3yOfTheSource";
  }

  private void assertMasked(final Throwable failure, final String path) {
    assertThat(failure).isNotNull();
    final StringWriter trace = new StringWriter();
    failure.printStackTrace(new PrintWriter(trace));
    assertThat(trace.toString()).contains(address + path + "?*****").doesNotContain("hunter2secret", "k3yOfTheSource");
  }
}
