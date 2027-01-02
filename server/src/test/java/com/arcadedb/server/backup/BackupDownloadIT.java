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
package com.arcadedb.server.backup;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.ServerControlPlane;
import com.arcadedb.server.http.handler.BackupArchiveReadProbe;
import com.arcadedb.server.security.ServerSecurity;
import com.arcadedb.utility.FileUtils;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

/**
 * Issue #15629: {@code GET} and {@code DELETE /api/v1/server/backups/{database}/{archive}} download and remove an archive of the node
 * that is asked.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class BackupDownloadIT extends BaseGraphServerTest {
  private static final String BACKUP_ROOT     = "./target/backups-download15629";
  private static final String RESTORED        = "restored15629";
  private static final String TENANT          = "tenant15629";
  private static final String TENANT_PASSWORD = "tenant-password-15629";
  private static final String DIGEST          = "0123456789abcdef".repeat(4);
  private static final long   LARGE           = 256L * 1024 * 1024;
  private static final int    MAX_READ        = 64 * 1024;

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    FileUtils.deleteRecursively(new File(BACKUP_ROOT));
    config.setValue(GlobalConfiguration.SERVER_BACKUP_DIRECTORY, BACKUP_ROOT);
  }

  @AfterEach
  void deleteArchives() {
    FileUtils.deleteRecursively(new File(BACKUP_ROOT));
  }

  @ParameterizedTest
  @EnumSource(HttpClient.Version.class)
  void downloadReturnsTheExactBytes(final HttpClient.Version version) throws Exception {
    final JSONObject trigger = postCommand("trigger backup " + getDatabaseName());
    final String archive = trigger.getString("fileName");

    final HttpResponse<byte[]> response = connectedClient(version)
        .send(request(getDatabaseName(), archive).GET().build(), HttpResponse.BodyHandlers.ofByteArray());

    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(sha256(response.body())).isEqualTo(trigger.getString("sha256"));
    assertThat(header(response, "ETag")).isEqualTo("\"" + trigger.getString("sha256") + "\"");
    assertThat(header(response, "Content-Type")).isEqualTo("application/zip");
    assertThat(header(response, "Content-Length")).isEqualTo(String.valueOf(trigger.getLong("size")));
    assertThat(header(response, "Accept-Ranges")).isEqualTo("bytes");
    assertThat(header(response, "Content-Disposition")).isEqualTo("attachment; filename=\"" + archive + "\"");
  }

  /** A HEAD answers the size and the digest without reading the archive. */
  @Test
  void headAnswersTheHeadersOnly() throws Exception {
    final byte[] content = randomBytes(10_000);
    final Path archive = placeArchive(getDatabaseName(), "head.zip", content);
    Files.writeString(digestOf(archive), DIGEST);

    try (final BackupArchiveReadProbe probe = new BackupArchiveReadProbe(() -> {
    })) {
      final HttpResponse<byte[]> response = send(
          request(getDatabaseName(), "head.zip").header("Range", "bytes=0-9").method("HEAD", HttpRequest.BodyPublishers.noBody()));
      assertThat(response.statusCode()).as("a Range applies to GET only").isEqualTo(200);
      assertThat(header(response, "Content-Length")).isEqualTo("10000");
      assertThat(header(response, "ETag")).isEqualTo("\"" + DIGEST + "\"");
      assertThat(probe.reads).hasValue(0);
    }
  }

  @Test
  void downloadedArchiveRestoresIntoANewDatabase() throws Exception {
    final Database source = getServerDatabase(0, getDatabaseName());
    source.getSchema().createDocumentType("Kept15629");
    source.transaction(() -> source.newDocument("Kept15629").set("name", "downloaded").save());

    final String archive = postCommand("trigger backup " + getDatabaseName()).getString("fileName");
    final HttpResponse<byte[]> response = get(getDatabaseName(), archive);
    assertThat(response.statusCode()).isEqualTo(200);

    // What is restored is the bytes that were downloaded, under a name of their own
    delete(getDatabaseName(), archive);
    placeArchive(getDatabaseName(), "downloaded.zip", response.body());
    postCommand("restore backup " + getDatabaseName() + " downloaded.zip as " + RESTORED);
    try {
      assertThat(getServer(0).getDatabaseForOperator(RESTORED).countType("Kept15629", false)).isEqualTo(1);
    } finally {
      postCommand("drop database " + RESTORED);
    }
  }

  /** What an older server leaves: an archive with no digest file beside it. */
  @Test
  void anArchiveWithoutDigestDownloadsWithoutETag() throws Exception {
    final byte[] content = randomBytes(1_000);
    placeArchive(getDatabaseName(), "older.zip", content);

    final HttpResponse<byte[]> response = get(getDatabaseName(), "older.zip");

    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(response.body()).isEqualTo(content);
    assertThat(response.headers().firstValue("ETag")).isEmpty();
  }

  @Test
  void anEmptyArchiveIsServed() throws Exception {
    placeArchive(getDatabaseName(), "empty.zip", new byte[0]);

    assertThat(get(getDatabaseName(), "empty.zip").body()).isEmpty();
    assertThat(getRange("empty.zip", "bytes=0-").statusCode()).isEqualTo(416);
  }

  @Test
  void aRangeResumesAPartialDownload() throws Exception {
    final byte[] content = randomBytes(300_001);
    final Path archive = placeArchive(getDatabaseName(), "ranged.zip", content);
    Files.writeString(digestOf(archive), DIGEST);

    final HttpResponse<byte[]> first = getRange("ranged.zip", "bytes=0-99999");
    final HttpResponse<byte[]> second = send(
        request(getDatabaseName(), "ranged.zip").header("Range", "bytes=100000-").header("If-Range", "\"" + DIGEST + "\""));

    assertThat(first.statusCode()).isEqualTo(206);
    assertThat(header(first, "Content-Range")).isEqualTo("bytes 0-99999/300001");
    assertThat(header(first, "Content-Length")).isEqualTo("100000");
    assertThat(second.statusCode()).isEqualTo(206);
    assertThat(header(second, "Content-Range")).isEqualTo("bytes 100000-300000/300001");
    assertThat(header(second, "ETag")).isEqualTo("\"" + DIGEST + "\"");

    final byte[] joined = Arrays.copyOf(first.body(), content.length);
    System.arraycopy(second.body(), 0, joined, first.body().length, second.body().length);
    assertThat(joined).isEqualTo(content);

    final HttpResponse<byte[]> pastTheEnd = getRange("ranged.zip", "bytes=300000-99999999999999999999999");
    assertThat(pastTheEnd.statusCode()).as("the last position is cut at the end of the archive").isEqualTo(206);
    assertThat(header(pastTheEnd, "Content-Range")).isEqualTo("bytes 300000-300000/300001");
  }

  @Test
  void aSuffixRangeReturnsTheEndOfTheArchive() throws Exception {
    final byte[] content = randomBytes(1_000);
    placeArchive(getDatabaseName(), "suffix.zip", content);

    final HttpResponse<byte[]> last = getRange("suffix.zip", "bytes=-10");
    assertThat(last.statusCode()).isEqualTo(206);
    assertThat(header(last, "Content-Range")).isEqualTo("bytes 990-999/1000");
    assertThat(last.body()).isEqualTo(Arrays.copyOfRange(content, 990, 1_000));

    final HttpResponse<byte[]> longer = getRange("suffix.zip", "bytes=-5000");
    assertThat(longer.statusCode()).isEqualTo(206);
    assertThat(header(longer, "Content-Range")).isEqualTo("bytes 0-999/1000");
    assertThat(longer.body()).isEqualTo(content);
  }

  @Test
  void aRangeThatIsNotOneValidRangeGetsTheWholeArchive() throws Exception {
    final byte[] content = randomBytes(1_000);
    placeArchive(getDatabaseName(), "whole.zip", content);

    for (final String range : new String[] { "bytes=", "bytes=-", "bytes=abc-", "bytes=10-5", "bytes=+1-5", "bytes=1--5", "bytes=1",
        "items=0-9", "bytes 0-9", "bytes=0-9,20-29" }) {
      final HttpResponse<byte[]> response = getRange("whole.zip", range);
      assertThat(response.statusCode()).as(range).isEqualTo(200);
      assertThat(response.headers().firstValue("Content-Range")).as(range).isEmpty();
      assertThat(response.body()).as(range).isEqualTo(content);
    }
  }

  @Test
  void aRangePastTheEndIs416() throws Exception {
    placeArchive(getDatabaseName(), "short.zip", randomBytes(1_000));

    for (final String range : new String[] { "bytes=1000-", "bytes=5000-6000", "bytes=99999999999999999999999-", "bytes=-0" }) {
      final HttpResponse<byte[]> response = getRange("short.zip", range);
      assertThat(response.statusCode()).as(range).isEqualTo(416);
      assertThat(header(response, "Content-Range")).as(range).isEqualTo("bytes */1000");
    }
  }

  @Test
  void aStaleIfRangeGetsTheWholeArchive() throws Exception {
    final byte[] content = randomBytes(1_000);
    final Path archive = placeArchive(getDatabaseName(), "replaced.zip", content);

    final HttpRequest.Builder stale = request(getDatabaseName(), "replaced.zip").header("Range", "bytes=10-")
        .header("If-Range", "\"" + "f".repeat(64) + "\"");
    assertThat(send(stale).statusCode()).as("no digest to compare with").isEqualTo(200);

    Files.writeString(digestOf(archive), DIGEST);
    final HttpResponse<byte[]> response = send(stale);
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(response.body()).isEqualTo(content);
  }

  @Test
  void invalidNamesAre404() throws Exception {
    final Path archive = placeArchive(getDatabaseName(), "x.zip", randomBytes(100));
    Files.writeString(digestOf(archive), DIGEST);
    final Path partial = Files.writeString(archive.resolveSibling("x.zip.partial"), "partial");
    final Path notes = Files.writeString(archive.resolveSibling("notes.txt"), "notes");
    // In the parent of the database's directory, which is where the traversal names point
    final Path outside = Files.writeString(archive.getParent().resolveSibling("x.zip"), "outside");

    for (final String raw : new String[] { "%2e%2e%2fx.zip", "..%2fx.zip", "..%5cx.zip", "%252e%252e%252fx.zip", "notes.txt", "x.zip.partial",
        "x.zip.sha256", "unknown.zip", "x.zip%00.zip", "x.zip%3Fy.zip", "%20", "n".repeat(300) + ".zip" })
      for (final String method : new String[] { "GET", "DELETE" }) {
        final HttpResponse<byte[]> response = send(
            rawRequest(getDatabaseName() + "/" + raw).method(method, HttpRequest.BodyPublishers.noBody()));
        final String body = new String(response.body(), StandardCharsets.UTF_8);
        assertThat(response.statusCode()).as(method + " " + raw + ": " + body).isEqualTo(404);
        assertThat(body).as(method + " " + raw).contains("error").doesNotContain("backups-download15629")
            .doesNotContain(new File("").getAbsolutePath());
      }

    assertThat(List.of(archive, digestOf(archive), partial, notes, outside)).allSatisfy(file -> assertThat(file).exists());
  }

  @Test
  void anUnknownDatabaseIs404() throws Exception {
    placeArchive(getDatabaseName(), "x.zip", randomBytes(100));
    Files.writeString(directoryOf(getDatabaseName()).resolveSibling("x.zip"), "outside");

    for (final String database : new String[] { "unknown15629", "%2e%2e", "a%2e%2e%2fb", "a%5cb", getDatabaseName() + "%3Fx" }) {
      assertThat(send(rawRequest(database + "/x.zip").GET()).statusCode()).as(database).isEqualTo(404);
      assertThat(send(rawRequest(database + "/x.zip").DELETE()).statusCode()).as(database).isEqualTo(404);
    }
    assertThat(directoryOf(getDatabaseName()).resolve("x.zip")).exists();
  }

  @Test
  void aNonRootUserIs403() throws Exception {
    final Path archive = placeArchive(getDatabaseName(), "guarded.zip", randomBytes(100));
    final ServerSecurity security = getServer(0).getSecurity();
    security.createUser(new JSONObject().put("name", TENANT).put("password", security.encodePassword(TENANT_PASSWORD))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray(new String[] { "admin" }))));
    try {
      final String tenant = basic(TENANT, TENANT_PASSWORD);
      assertThat(send(request(getDatabaseName(), "guarded.zip").setHeader("Authorization", tenant).GET()).statusCode()).isEqualTo(403);
      assertThat(send(request(getDatabaseName(), "guarded.zip").setHeader("Authorization", tenant).DELETE()).statusCode()).isEqualTo(403);
      assertThat(send(request(getDatabaseName(), "unknown.zip").setHeader("Authorization", tenant).GET()).statusCode())
          .as("not told which archives exist").isEqualTo(403);
    } finally {
      security.dropUser(TENANT);
    }
    final HttpRequest anonymous = HttpRequest.newBuilder(request(getDatabaseName(), "guarded.zip").build().uri()).GET().build();
    assertThat(HttpClient.newHttpClient().send(anonymous, HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(401);
    assertThat(archive).exists();
  }

  /** The names are decoded once: a percent sign that is left after that belongs to the name. */
  @Test
  void aDatabaseNameWithASpaceIsServed() throws Exception {
    for (final String database : new String[] { "my database", "my+database", "my%20database" }) {
      final byte[] content = randomBytes(100);
      placeArchive(database, "a%41.zip", content);

      final HttpResponse<byte[]> response = get(database, "a%41.zip");
      assertThat(response.statusCode()).as(database).isEqualTo(200);
      assertThat(response.body()).as(database).isEqualTo(content);
      assertThat(get(database, "aA.zip").statusCode()).as(database).isEqualTo(404);
      assertThat(delete(database, "a%41.zip").statusCode()).as(database).isEqualTo(200);
      assertThat(directoryOf(database).resolve("a%41.zip")).doesNotExist();
    }
  }

  @Test
  void anArchiveNameWithQuotesOrNonAsciiIsServed() throws Exception {
    final String[][] expected = { //
        { "a\"b;c.zip", "attachment; filename=\"a_b;c.zip\"; filename*=UTF-8''a%22b%3Bc.zip" }, //
        { "caf\u00e9 \u65e5.zip", "attachment; filename=\"caf_ _.zip\"; filename*=UTF-8''caf%C3%A9%20%E6%97%A5.zip" }, //
        { "a\r\nX-Injected: 1.zip", "attachment; filename=\"a__X-Injected: 1.zip\"; filename*=UTF-8''a%0D%0AX-Injected%3A%201.zip" }, //
        { "what?.zip", "attachment; filename=\"what?.zip\"" } };

    for (final String[] name : expected) {
      final byte[] content = randomBytes(100);
      placeArchive(getDatabaseName(), name[0], content);

      final HttpResponse<byte[]> response = get(getDatabaseName(), name[0]);
      assertThat(response.statusCode()).as(name[0]).isEqualTo(200);
      assertThat(response.body()).as(name[0]).isEqualTo(content);
      assertThat(header(response, "Content-Disposition")).isEqualTo(name[1]);
      assertThat(response.headers().firstValue("X-Injected")).isEmpty();
    }
  }

  @Test
  @Tag("slow")
  void aLargeArchiveIsStreamed() throws Exception {
    placeSparseArchive("large.zip", LARGE);

    try (final BackupArchiveReadProbe probe = new BackupArchiveReadProbe(() -> {
    })) {
      final HttpResponse<InputStream> response = connectedClient(HttpClient.Version.HTTP_2)
          .send(request(getDatabaseName(), "large.zip").GET().build(), HttpResponse.BodyHandlers.ofInputStream());
      assertThat(response.statusCode()).isEqualTo(200);
      try (final InputStream in = response.body()) {
        assertThat(drain(in)).isEqualTo(LARGE);
      }
      assertThat(probe.largestRead.get()).isBetween(1, MAX_READ);
      awaitClosed(probe);
    }
  }

  /** The archive becomes shorter once its length is announced: what is sent must not look complete, whatever was already on the wire. */
  @ParameterizedTest
  @EnumSource(HttpClient.Version.class)
  void anArchiveCutShortDuringTheDownloadBreaksTheTransfer(final HttpClient.Version version) throws Exception {
    final HttpClient client = HttpClient.newBuilder().version(version).build();
    // Less than one buffer, so no byte of it is sent yet when the end is found; and more than the buffers between the two ends hold
    for (final long size : new long[] { 5_000, 8L * 1024 * 1024 }) {
      final Path archive = placeSparseArchive("cut.zip", size);
      // Every attempt is cut: the client sends a GET again when the connection ends before any byte of the response
      try (final BackupArchiveReadProbe probe = new BackupArchiveReadProbe(() -> truncate(archive, archive.toFile().length() / 2))) {
        assertThatThrownBy(() -> {
          final HttpResponse<byte[]> response = client.send(request(getDatabaseName(), "cut.zip").GET().build(),
              HttpResponse.BodyHandlers.ofByteArray());
          throw new AssertionError("Answered " + response.statusCode() + " with " + response.body().length + " bytes of " + size);
        }).isInstanceOf(IOException.class);
        awaitClosed(probe);
      }
    }
    placeArchive(getDatabaseName(), "cut.zip", randomBytes(10));
    assertThat(get(getDatabaseName(), "cut.zip").statusCode()).as("the server still answers").isEqualTo(200);
  }

  /** The open file outlives its name, so an archive that retention removes meanwhile is still downloaded whole. */
  @Test
  void anArchiveDeletedDuringTheDownloadCompletes() throws Exception {
    final byte[] content = randomBytes(1_000_000);
    final Path archive = placeArchive(getDatabaseName(), "unlinked.zip", content);

    try (final BackupArchiveReadProbe probe = new BackupArchiveReadProbe(() -> archive.toFile().delete())) {
      assertThat(get(getDatabaseName(), "unlinked.zip").body()).isEqualTo(content);
      awaitClosed(probe);
    }
    assertThat(archive).doesNotExist();
  }

  @Test
  @Tag("slow")
  @Timeout(180)
  void aClientThatStopsReadingReleasesTheWorker() throws Exception {
    placeSparseArchive("unread.zip", LARGE);
    final ContextConfiguration config = getServer(0).getConfiguration();
    final Object previous = config.getValue(GlobalConfiguration.SERVER_HTTP_STREAMING_WRITE_TIMEOUT);
    config.setValue(GlobalConfiguration.SERVER_HTTP_STREAMING_WRITE_TIMEOUT, 500);
    final List<String> log = new CopyOnWriteArrayList<>();
    final Logger logger = captureLog(log);

    try (final BackupArchiveReadProbe probe = new BackupArchiveReadProbe(() -> {
    }); final Socket socket = new Socket()) {
      socket.setReceiveBufferSize(4096);
      socket.connect(new InetSocketAddress("127.0.0.1", getServerHttpPort()), 30_000);
      socket.getOutputStream().write(("GET /api/v1/server/backups/" + getDatabaseName() + "/unread.zip HTTP/1.1\r\nHost: localhost\r\n"
          + "Authorization: " + basic("root", DEFAULT_PASSWORD_FOR_TESTS) + "\r\n\r\n").getBytes(StandardCharsets.US_ASCII));

      // Nothing is read while the socket stays open: the handler leaves only if it gives up by itself
      Awaitility.await().atMost(120, TimeUnit.SECONDS).until(() -> probe.opened.get() == 1);
      awaitClosed(probe);
      assertThat(probe.reads.get()).as("the download was cut, not served").isLessThan((int) (LARGE / MAX_READ));
      Awaitility.await().atMost(60, TimeUnit.SECONDS)
          .untilAsserted(() -> assertThat(linesWith(log, "unread.zip", "download")).singleElement().asString().contains("not completed"));
    } finally {
      LogManager.instance().setLogger(logger);
      config.setValue(GlobalConfiguration.SERVER_HTTP_STREAMING_WRITE_TIMEOUT, previous);
    }
  }

  /**
   * The same on HTTP/2, where the writer waits for the client to grant more window. The smaller size is just above the 16 MB the JDK
   * client grants a stream, so what cannot be sent is the last piece, which is flushed when the response is closed.
   */
  @ParameterizedTest
  @CsvSource({ "false,268435456", "true,268435456", "false,16785408", "true,16785408" })
  @Tag("slow")
  @Timeout(180)
  void anHttp2ClientThatStopsReadingReleasesTheWorker(final boolean secondStream, final long size) throws Exception {
    placeSparseArchive("unread2.zip", size);
    placeArchive(getDatabaseName(), "small.zip", randomBytes(10));
    final ContextConfiguration config = getServer(0).getConfiguration();
    final Object previous = config.getValue(GlobalConfiguration.SERVER_HTTP_STREAMING_WRITE_TIMEOUT);
    final List<String> log = new CopyOnWriteArrayList<>();
    final Logger logger = captureLog(log);
    final HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_2).build();
    try {
      if (secondStream)
        assertThat(client.send(request(getDatabaseName(), "small.zip").build(), HttpResponse.BodyHandlers.ofByteArray()).statusCode())
            .isEqualTo(200);
      // Only now: on a loaded machine the download above could exceed it
      config.setValue(GlobalConfiguration.SERVER_HTTP_STREAMING_WRITE_TIMEOUT, 500);
      try (final BackupArchiveReadProbe probe = new BackupArchiveReadProbe(() -> {
      })) {
        final HttpResponse<InputStream> response = client.send(request(getDatabaseName(), "unread2.zip").build(),
            HttpResponse.BodyHandlers.ofInputStream());
        assertThat(response.version()).isEqualTo(HttpClient.Version.HTTP_2);
        awaitClosed(probe);
        Awaitility.await().atMost(60, TimeUnit.SECONDS).untilAsserted(
            () -> assertThat(linesWith(log, "unread2.zip", "download")).singleElement().asString().contains("not completed"));
        try (final InputStream in = response.body()) {
          assertThatThrownBy(() -> drain(in)).isInstanceOf(IOException.class);
        }
      }
    } finally {
      client.shutdownNow();
      LogManager.instance().setLogger(logger);
      config.setValue(GlobalConfiguration.SERVER_HTTP_STREAMING_WRITE_TIMEOUT, previous);
    }
    assertThat(get(getDatabaseName(), "small.zip").statusCode()).isEqualTo(200);
  }

  /** The archive is replaced between its opening and the reading of its digest: the bytes and the ETag are of the same archive. */
  @Test
  void anArchiveReplacedWhileItIsOpenedIsServedWithItsOwnETag() throws Exception {
    final Path archive = placeArchive(getDatabaseName(), "swapped.zip", "OLD".getBytes(StandardCharsets.US_ASCII));
    Files.writeString(digestOf(archive), "a".repeat(64));

    final AtomicBoolean replaced = new AtomicBoolean();
    try (final BackupArchiveReadProbe probe = new BackupArchiveReadProbe(() -> {
    }, () -> {
      if (replaced.compareAndSet(false, true))
        replace(archive, "NEW", "b".repeat(64));
    })) {
      final HttpResponse<byte[]> response = get(getDatabaseName(), "swapped.zip");
      assertThat(response.statusCode()).isEqualTo(200);
      assertThat(new String(response.body(), StandardCharsets.US_ASCII)).isEqualTo("NEW");
      assertThat(header(response, "ETag")).isEqualTo("\"" + "b".repeat(64) + "\"");
      awaitClosed(probe);
    }
  }

  /** It never stops being replaced: served without an ETag, so no range of another archive is joined to it. */
  @Test
  void anArchiveThatKeepsBeingReplacedHasNoETag() throws Exception {
    final Path archive = placeArchive(getDatabaseName(), "swapped.zip", "OLD".getBytes(StandardCharsets.US_ASCII));
    Files.writeString(digestOf(archive), "a".repeat(64));

    try (final BackupArchiveReadProbe probe = new BackupArchiveReadProbe(() -> {
    }, () -> replace(archive, "NEW", "b".repeat(64)))) {
      final HttpResponse<byte[]> response = send(request(getDatabaseName(), "swapped.zip").header("Range", "bytes=1-")
          .header("If-Range", "\"" + "b".repeat(64) + "\""));
      assertThat(response.statusCode()).isEqualTo(200);
      assertThat(response.headers().firstValue("ETag")).isEmpty();
      assertThat(response.body()).hasSize(3);
      assertThat(probe.opened.get()).isBetween(2, 10);
      awaitClosed(probe);
    }
  }

  @Test
  void anUnreadableArchiveIs500WithoutItsPath() throws Exception {
    final Path archive = placeArchive(getDatabaseName(), "denied.zip", randomBytes(10));
    assumeThat(Files.getFileStore(archive).supportsFileAttributeView("posix")).isTrue();
    Files.setPosixFilePermissions(archive, PosixFilePermissions.fromString("---------"));
    assumeThat(Files.isReadable(archive)).as("permissions are enforced").isFalse();

    assertFailsWithoutAPath(get(getDatabaseName(), "denied.zip"));
  }

  @Test
  void anArchiveThatCannotBeDeletedIs500WithoutItsPath() throws Exception {
    final Path archive = placeArchive(getDatabaseName(), "kept.zip", randomBytes(10));
    assumeThat(Files.getFileStore(archive).supportsFileAttributeView("posix")).isTrue();
    Files.setPosixFilePermissions(archive.getParent(), PosixFilePermissions.fromString("r-xr-xr-x"));
    try {
      assumeThat(Files.isWritable(archive.getParent())).as("permissions are enforced").isFalse();
      assertFailsWithoutAPath(delete(getDatabaseName(), "kept.zip"));
      assertThat(archive).exists();
    } finally {
      Files.setPosixFilePermissions(archive.getParent(), PosixFilePermissions.fromString("rwxr-xr-x"));
    }
  }

  private static void assertFailsWithoutAPath(final HttpResponse<byte[]> response) {
    final String body = new String(response.body(), StandardCharsets.UTF_8);
    assertThat(response.statusCode()).as(body).isEqualTo(500);
    assertThat(body).contains("error").doesNotContain("backups-download15629").doesNotContain(new File("").getAbsolutePath());
  }

  @Test
  void anArchiveThatIsASymbolicLinkIs404() throws Exception {
    final Path outside = Files.writeString(Files.createDirectories(directoryOf("elsewhere15629")).resolve("outside.zip"), "outside");
    final Path link = Files.createSymbolicLink(Files.createDirectories(directoryOf(getDatabaseName())).resolve("link.zip"), outside);

    assertThat(get(getDatabaseName(), "link.zip").statusCode()).isEqualTo(404);
    assertThat(delete(getDatabaseName(), "link.zip").statusCode()).isEqualTo(404);
    assertThat(Files.isSymbolicLink(link)).isTrue();
    assertThat(outside).hasContent("outside");
  }

  /** The directory of the archives may be a link, or be reached through one: only the archive itself may not. */
  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void aBackupDirectoryBehindASymbolicLinkIsServed(final boolean parentIsTheLink) throws Exception {
    final Path root = new ServerControlPlane(getServer(0)).resolveBackupDirectory();
    final Path real = Files.createDirectories(root.resolve("real15629").resolve(getDatabaseName()));
    final byte[] content = randomBytes(100);
    Files.write(real.resolve("linked.zip"), content);

    final ContextConfiguration config = getServer(0).getConfiguration();
    final Path link = parentIsTheLink ? Files.createSymbolicLink(root.resolve("link15629"), real.getParent()) :
        Files.createSymbolicLink(root.resolve(getDatabaseName()), real);
    try {
      if (parentIsTheLink)
        config.setValue(GlobalConfiguration.SERVER_BACKUP_DIRECTORY, BACKUP_ROOT + "/link15629");
      assertThat(get(getDatabaseName(), "linked.zip").body()).isEqualTo(content);
      assertThat(delete(getDatabaseName(), "linked.zip").statusCode()).isEqualTo(200);
      assertThat(real.resolve("linked.zip")).doesNotExist();
    } finally {
      config.setValue(GlobalConfiguration.SERVER_BACKUP_DIRECTORY, BACKUP_ROOT);
      Files.delete(link);
    }
  }

  /** A quote in a name is escaped, so the name cannot end its field and start another one. */
  @Test
  void aQuoteInANameCannotForgeAFieldOfTheLog() throws Exception {
    final String name = "a', remote address 'forged.zip";
    placeArchive(getDatabaseName(), name, randomBytes(10));
    final List<String> log = new CopyOnWriteArrayList<>();
    final Logger logger = captureLog(log);
    try {
      assertThat(get(getDatabaseName(), name).statusCode()).isEqualTo(200);
      Awaitility.await().atMost(60, TimeUnit.SECONDS).until(() -> !linesWith(log, "forged.zip").isEmpty());
      assertThat(delete(getDatabaseName(), name).statusCode()).isEqualTo(200);
      assertThat(linesWith(log, "forged.zip")).hasSize(2)
          .allSatisfy(line -> assertThat(line).contains("archive 'a\\', remote address \\'forged.zip', remote address "));
    } finally {
      LogManager.instance().setLogger(logger);
    }
  }

  @Test
  void deleteRemovesTheArchiveAndItsDigest() throws Exception {
    final String archive = postCommand("trigger backup " + getDatabaseName()).getString("fileName");
    final Path file = directoryOf(getDatabaseName()).resolve(archive);
    assertThat(digestOf(file)).exists();

    final HttpResponse<byte[]> response = delete(getDatabaseName(), archive);

    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(new JSONObject(new String(response.body(), StandardCharsets.UTF_8)).toMap()).isEqualTo(new JSONObject().put("result", "ok").toMap());
    assertThat(file).doesNotExist();
    assertThat(digestOf(file)).doesNotExist();
    assertThat(delete(getDatabaseName(), archive).statusCode()).isEqualTo(404);
  }

  @Test
  void eachDownloadAndDeleteIsLoggedOnOneLine() throws Exception {
    final String name = "logged\nINFO forged.zip";
    placeArchive(getDatabaseName(), name, randomBytes(1_000));
    final List<String> log = new CopyOnWriteArrayList<>();
    final Logger logger = captureLog(log);
    try {
      assertThat(get(getDatabaseName(), name).statusCode()).isEqualTo(200);
      Awaitility.await().atMost(60, TimeUnit.SECONDS).until(() -> !linesWith(log, "forged.zip").isEmpty());
      assertThat(linesWith(log, "forged.zip")).singleElement().asString().startsWith("INFO ").doesNotContain("\n")
          .contains("root", getDatabaseName(), "logged?INFO forged.zip", "127.0.0.1", "1000 of 1000 bytes").doesNotContain("not completed");

      log.clear();
      assertThat(delete(getDatabaseName(), name).statusCode()).isEqualTo(200);
      assertThat(linesWith(log, "forged.zip")).singleElement().asString().startsWith("INFO ").doesNotContain("\n")
          .contains("root", getDatabaseName(), "logged?INFO forged.zip", "127.0.0.1", "deleted");
    } finally {
      LogManager.instance().setLogger(logger);
    }
  }

  // ---------------------------------------------------------------------------------------------------------------

  private static void awaitClosed(final BackupArchiveReadProbe probe) {
    Awaitility.await().atMost(60, TimeUnit.SECONDS).until(() -> probe.opened.get() > 0 && probe.closed.get() == probe.opened.get());
  }

  private static List<String> linesWith(final List<String> log, final String... parts) {
    return log.stream().filter(line -> Arrays.stream(parts).allMatch(line::contains)).filter(line -> line.startsWith("INFO ")).toList();
  }

  /** Copies what is logged, formatted, into {@code lines} and answers the logger to put back. */
  private static Logger captureLog(final List<String> lines) {
    final Logger previous = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new Logger() {
      @Override
      public void log(final Object r, final Level level, final String message, final Throwable e, final String context, final Object a1,
          final Object a2, final Object a3, final Object a4, final Object a5, final Object a6, final Object a7, final Object a8,
          final Object a9, final Object a10, final Object a11, final Object a12, final Object a13, final Object a14, final Object a15,
          final Object a16, final Object a17) {
        lines.add(level + " " + String.format(message, a1, a2, a3, a4, a5, a6, a7, a8, a9, a10, a11, a12, a13, a14, a15, a16, a17));
        previous.log(r, level, message, e, context, a1, a2, a3, a4, a5, a6, a7, a8, a9, a10, a11, a12, a13, a14, a15, a16, a17);
      }

      @Override
      public void log(final Object r, final Level level, final String message, final Throwable e, final String context,
          final Object... args) {
        lines.add(level + " " + (args == null || args.length == 0 ? message : String.format(message, args)));
        previous.log(r, level, message, e, context, args);
      }

      @Override
      public void flush() {
        previous.flush();
      }
    });
    return previous;
  }

  private Path directoryOf(final String database) {
    return new ServerControlPlane(getServer(0)).resolveBackupDirectory().resolve(database);
  }

  private Path placeArchive(final String database, final String name, final byte[] content) throws IOException {
    return Files.write(Files.createDirectories(directoryOf(database)).resolve(name), content);
  }

  /** An archive of zeros that takes no room on the disk, where the file system has sparse files. */
  private Path placeSparseArchive(final String name, final long size) throws IOException {
    final Path archive = placeArchive(getDatabaseName(), name, new byte[0]);
    try (final FileChannel channel = FileChannel.open(archive, StandardOpenOption.WRITE)) {
      channel.position(size - 1);
      channel.write(ByteBuffer.wrap(new byte[1]));
    }
    return archive;
  }

  private static void truncate(final Path archive, final long size) {
    try (final FileChannel channel = FileChannel.open(archive, StandardOpenOption.WRITE)) {
      channel.truncate(size);
    } catch (final IOException e) {
      throw new AssertionError(e);
    }
  }

  /** Replaces the archive in the order a backup with {@code -o} does: the old digest goes first, the new one comes last. */
  private static void replace(final Path archive, final String content, final String digest) {
    try {
      Files.deleteIfExists(digestOf(archive));
      final Path partial = Files.writeString(archive.resolveSibling("swapped.partial"), content);
      Files.move(partial, archive, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
      Files.writeString(digestOf(archive), digest);
    } catch (final IOException e) {
      throw new AssertionError(e);
    }
  }

  private static long drain(final InputStream in) throws IOException {
    final byte[] buffer = new byte[MAX_READ];
    long total = 0;
    for (int n = in.read(buffer); n >= 0; n = in.read(buffer))
      total += n;
    return total;
  }

  private static byte[] randomBytes(final int size) {
    final byte[] bytes = new byte[size];
    new Random(15629).nextBytes(bytes);
    return bytes;
  }

  private static Path digestOf(final Path archive) {
    return archive.resolveSibling(archive.getFileName() + ".sha256");
  }

  private static String sha256(final byte[] content) throws Exception {
    return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content));
  }

  private static String header(final HttpResponse<?> response, final String name) {
    return response.headers().firstValue(name).orElse(null);
  }

  private static String basic(final String user, final String password) {
    return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8));
  }

  private HttpRequest.Builder request(final String database, final String archive) {
    return rawRequest(encode(database) + "/" + encode(archive));
  }

  private HttpRequest.Builder rawRequest(final String path) {
    return HttpRequest.newBuilder(URI.create(getServerHttpUrl("/api/v1/server/backups/" + path)))
        .header("Authorization", basic("root", DEFAULT_PASSWORD_FOR_TESTS));
  }

  private static String encode(final String segment) {
    return URLEncoder.encode(segment, StandardCharsets.UTF_8).replace("+", "%20");
  }

  /**
   * Over HTTP/1.1: the JDK client can lose its place in what the server sends while it upgrades a connection to HTTP/2, and then fails
   * with "Frame type(159) length(233657) exceeds MAX_FRAME_SIZE(16384)" although every frame of the server is valid.
   */
  private static HttpResponse<byte[]> send(final HttpRequest.Builder request) throws Exception {
    return HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()
        .send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
  }

  /** A client whose connection is already upgraded when the version is HTTP/2, by a request with a small answer: see {@link #send}. */
  private HttpClient connectedClient(final HttpClient.Version version) throws Exception {
    final HttpClient client = HttpClient.newBuilder().version(version).build();
    final HttpResponse<Void> response = client.send(request(getDatabaseName(), "missing.zip").GET().build(),
        HttpResponse.BodyHandlers.discarding());
    assertThat(response.statusCode()).isEqualTo(404);
    assertThat(response.version()).isEqualTo(version);
    return client;
  }

  private HttpResponse<byte[]> get(final String database, final String archive) throws Exception {
    return send(request(database, archive).GET());
  }

  private HttpResponse<byte[]> getRange(final String archive, final String range) throws Exception {
    return send(request(getDatabaseName(), archive).header("Range", range).GET());
  }

  private HttpResponse<byte[]> delete(final String database, final String archive) throws Exception {
    return send(request(database, archive).DELETE());
  }

  private JSONObject postCommand(final String command) throws Exception {
    final HttpResponse<byte[]> response = send(HttpRequest.newBuilder(URI.create(getServerHttpUrl("/api/v1/server")))
        .header("Authorization", basic("root", DEFAULT_PASSWORD_FOR_TESTS)).header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(new JSONObject().put("command", command).toString())));
    final String body = new String(response.body(), StandardCharsets.UTF_8);
    assertThat(response.statusCode()).as(body).isEqualTo(200);
    return new JSONObject(body);
  }
}
