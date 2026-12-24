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
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SecurityUserFileRepositoryTest {
  private static final String TEST_CONFIG_PATH = "target/test-security-users";

  @BeforeEach
  void setUp() {
    final File dir = new File(TEST_CONFIG_PATH);
    if (dir.exists())
      FileUtils.deleteRecursively(dir);
    dir.mkdirs();
  }

  @AfterEach
  void tearDown() {
    FileUtils.deleteRecursively(new File(TEST_CONFIG_PATH));
  }

  private static List<JSONObject> users(final int count) {
    final List<JSONObject> list = new ArrayList<>(count);
    for (int i = 0; i < count; i++)
      list.add(new JSONObject().put("name", "user" + i)
          .put("password", "secret-hash-" + i)
          .put("databases", new JSONObject().put("*", new JSONArray().put("admin"))));
    return list;
  }

  @Test
  void saveRoundTripsAllLines() throws Exception {
    final SecurityUserFileRepository repo = new SecurityUserFileRepository(TEST_CONFIG_PATH);
    repo.save(users(5));

    final List<JSONObject> reloaded = new SecurityUserFileRepository(TEST_CONFIG_PATH).getUsers();
    assertThat(reloaded).hasSize(5);
    assertThat(reloaded.get(0).getString("name")).isEqualTo("user0");
    assertThat(reloaded.get(4).getString("name")).isEqualTo("user4");
  }

  @Test
  void saveLeavesNoTempFilesBehind() throws Exception {
    final SecurityUserFileRepository repo = new SecurityUserFileRepository(TEST_CONFIG_PATH);
    repo.save(users(3));

    final File[] files = new File(TEST_CONFIG_PATH).listFiles();
    assertThat(files).isNotNull();
    for (final File f : files)
      assertThat(f.getName()).endsWith(SecurityUserFileRepository.FILE_NAME);
  }

  @Test
  void saveSetsOwnerOnlyPermissionsOnPosix() throws Exception {
    final SecurityUserFileRepository repo = new SecurityUserFileRepository(TEST_CONFIG_PATH);
    repo.save(users(2));

    final Path file = new File(TEST_CONFIG_PATH, SecurityUserFileRepository.FILE_NAME).toPath();
    final PosixFileAttributeView view = Files.getFileAttributeView(file, PosixFileAttributeView.class);
    if (view == null)
      return; // non-POSIX filesystem (e.g. Windows): nothing to assert

    final Set<PosixFilePermission> perms = view.readAttributes().permissions();
    assertThat(perms).containsExactlyInAnyOrder(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE);
  }

  @Test
  void concurrentSavesNeverProducePartialFile() throws Exception {
    final SecurityUserFileRepository repo = new SecurityUserFileRepository(TEST_CONFIG_PATH);
    // seed a valid file so readers always have something to read
    repo.save(users(10));

    final int writers = 6;
    final int readers = 6;
    final int iterations = 300;
    final ExecutorService pool = Executors.newFixedThreadPool(writers + readers);
    final CountDownLatch start = new CountDownLatch(1);
    final AtomicReference<Throwable> failure = new AtomicReference<>();

    for (int w = 0; w < writers; w++) {
      final int size = 5 + w; // distinct, always-valid payloads
      pool.submit(() -> {
        try {
          start.await();
          for (int i = 0; i < iterations && failure.get() == null; i++)
            repo.save(users(size));
        } catch (final Throwable t) {
          failure.compareAndSet(null, t);
        }
      });
    }

    for (int r = 0; r < readers; r++) {
      pool.submit(() -> {
        try {
          start.await();
          for (int i = 0; i < iterations && failure.get() == null; i++) {
            final List<JSONObject> loaded = new SecurityUserFileRepository(TEST_CONFIG_PATH).getUsers();
            // every observed snapshot must be a complete, parseable, non-empty file
            assertThat(loaded).isNotEmpty();
            for (final JSONObject u : loaded)
              assertThat(u.getString("name")).startsWith("user");
          }
        } catch (final Throwable t) {
          failure.compareAndSet(null, t);
        }
      });
    }

    start.countDown();
    pool.shutdown();
    assertThat(pool.awaitTermination(60, SECONDS)).isTrue();
    if (failure.get() != null)
      throw new AssertionError("Concurrent save/load observed a corrupt or partial file", failure.get());
  }

  /**
   * A blank line is not a record: an empty line at the end of a hand-edited file, or between two users, used to make the whole file
   * unreadable, and the server then started with the root user alone.
   */
  @Test
  void blankLinesAreSkipped() throws Exception {
    final List<JSONObject> users = users(3);
    final String text = "\n" + users.get(0) + "\n\n" + users.get(1) + "\r\n   \n" + users.get(2) + "\n\n\n";
    Files.writeString(new File(TEST_CONFIG_PATH, SecurityUserFileRepository.FILE_NAME).toPath(), text);

    final List<JSONObject> loaded = new SecurityUserFileRepository(TEST_CONFIG_PATH).loadRecords();
    assertThat(loaded).hasSize(3);
    assertThat(loaded.get(0).getString("name")).isEqualTo("user0");
    assertThat(loaded.get(2).getString("name")).isEqualTo("user2");

    Files.writeString(new File(TEST_CONFIG_PATH, SecurityUserFileRepository.FILE_NAME).toPath(), "\n\n");
    assertThat(new SecurityUserFileRepository(TEST_CONFIG_PATH).loadRecords()).isEmpty();
  }

  /** A line that is not JSON is refused with its number, so the message says what to fix. */
  @Test
  void aLineThatIsNotJsonIsReportedWithItsNumber() throws Exception {
    final List<JSONObject> users = users(2);
    Files.writeString(new File(TEST_CONFIG_PATH, SecurityUserFileRepository.FILE_NAME).toPath(),
        users.get(0) + "\n\n" + users.get(1) + "\n{\"name\":\"truncated\",\"passw\n");

    assertThatThrownBy(() -> new SecurityUserFileRepository(TEST_CONFIG_PATH).loadRecords()).isInstanceOf(JSONException.class)
        .hasMessageContaining("Line 4").hasMessageContaining(SecurityUserFileRepository.FILE_NAME);
  }

  /**
   * The exception of a line that cannot be parsed ends up in the server log with its stack trace, and a line of this file is a
   * user record: neither the message nor a chained cause may quote it.
   */
  @Test
  void aLineThatIsNotJsonIsReportedWithoutItsContent() throws Exception {
    final List<JSONObject> users = users(1);
    Files.writeString(new File(TEST_CONFIG_PATH, SecurityUserFileRepository.FILE_NAME).toPath(),
        users.get(0) + "\n{\"name\":\"alice\",\"password\":\"PBKDF2WithHmacSHA256$65536$c2FsdA==$aGFzaA\n\"onlyAString\"\n");

    assertThatThrownBy(() -> new SecurityUserFileRepository(TEST_CONFIG_PATH).loadRecords()).isInstanceOf(JSONException.class)
        .hasMessageContaining("Line 2").satisfies(e -> assertNothingInTheChainQuotes(e, "alice", "PBKDF2", "c2FsdA"));

    // A LINE THAT IS VALID JSON BUT NOT AN OBJECT IS QUOTED BY THE PARSER TOO
    Files.writeString(new File(TEST_CONFIG_PATH, SecurityUserFileRepository.FILE_NAME).toPath(), users.get(0) + "\n\"onlyAString\"\n");
    assertThatThrownBy(() -> new SecurityUserFileRepository(TEST_CONFIG_PATH).loadRecords()).isInstanceOf(JSONException.class)
        .hasMessageContaining("Line 2").satisfies(e -> assertNothingInTheChainQuotes(e, "onlyAString"));
  }

  /**
   * A line holds one record. Text after the first JSON object used to be ignored: of two records joined on one line (a lost
   * line break in a hand edit) only the first loaded, and the next save wrote the file without the second user.
   */
  @Test
  void aLineWithTextAfterItsRecordIsRefusedInsteadOfLoadedInPart() throws Exception {
    final List<JSONObject> users = users(3);
    final Path file = new File(TEST_CONFIG_PATH, SecurityUserFileRepository.FILE_NAME).toPath();

    for (final String trailing : new String[] { users.get(2).toString(), " " + users.get(2), " junk", "]", ",", "\"secret-hash-2\"" }) {
      Files.writeString(file, users.get(0) + "\n" + users.get(1) + trailing + "\n");
      assertThatThrownBy(() -> new SecurityUserFileRepository(TEST_CONFIG_PATH).loadRecords()).as("trailing text: %s", trailing)
          .isInstanceOf(JSONException.class).hasMessageContaining("Line 2").hasMessageContaining(SecurityUserFileRepository.FILE_NAME)
          .satisfies(e -> assertNothingInTheChainQuotes(e, "user1", "user2", "secret-hash"));
    }

    // WHITE SPACE AFTER THE RECORD IS NOT TEXT: AN EDITOR LEAVES IT AT THE END OF A LINE
    Files.writeString(file, users.get(0) + "  \t\r\n" + users.get(1) + " \n");
    final List<JSONObject> loaded = new SecurityUserFileRepository(TEST_CONFIG_PATH).loadRecords();
    assertThat(loaded).hasSize(2);
    assertThat(loaded.get(0).getString("name")).isEqualTo("user0");
    assertThat(loaded.get(1).getString("name")).isEqualTo("user1");
    assertThat(loaded.get(1).toString()).isEqualTo(users.get(1).toString());
  }

  /** A user name outside ASCII reads back as it was written, whatever the platform charset: save() always writes UTF-8. */
  @Test
  void aNameOutsideAsciiReadsBackAsWritten() throws Exception {
    final List<JSONObject> users = users(2);
    users.get(1).put("name", "andr\u00e9-\u65e5\u672c");
    new SecurityUserFileRepository(TEST_CONFIG_PATH).save(users);

    final List<JSONObject> loaded = new SecurityUserFileRepository(TEST_CONFIG_PATH).loadRecords();
    assertThat(loaded).hasSize(2);
    assertThat(loaded.get(1).getString("name")).isEqualTo("andr\u00e9-\u65e5\u672c");
  }

  /**
   * A file that is not UTF-8 (hand-edited in another charset) is refused as a file that cannot be loaded, so the caller
   * preserves it. Decoded leniently its names would load with replacement characters, "andr\u00e9" and "andr\u00e8" as the same
   * user, and the next save would write them over the only copy of the real ones.
   */
  @Test
  void aFileThatIsNotUtf8IsRefusedInsteadOfLoadedWithOtherNames() throws Exception {
    final List<JSONObject> users = users(3);
    users.get(1).put("name", "andr\u00e9");
    users.get(2).put("name", "andr\u00e8");
    final String text = users.get(0) + "\n" + users.get(1) + "\n" + users.get(2) + "\n";
    Files.write(new File(TEST_CONFIG_PATH, SecurityUserFileRepository.FILE_NAME).toPath(), text.getBytes(StandardCharsets.ISO_8859_1));

    assertThatThrownBy(() -> new SecurityUserFileRepository(TEST_CONFIG_PATH).loadRecords()).isInstanceOf(IOException.class)
        .hasMessageContaining(SecurityUserFileRepository.FILE_NAME).hasMessageContaining("UTF-8")
        .satisfies(e -> assertNothingInTheChainQuotes(e, "andr", "secret-hash"));
  }

  private static void assertNothingInTheChainQuotes(final Throwable thrown, final String... recordContent) {
    for (Throwable t = thrown; t != null; t = t.getCause())
      assertThat(String.valueOf(t.getMessage())).doesNotContain(recordContent);
  }
}
