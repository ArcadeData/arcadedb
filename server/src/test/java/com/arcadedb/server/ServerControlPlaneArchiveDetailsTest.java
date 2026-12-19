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

import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15629: the size and digest in the answer of {@code trigger backup} never turn a finished backup into a failure, and what
 * the server takes for the digest of an archive.
 */
class ServerControlPlaneArchiveDetailsTest {
  private static final String SIXTY_THREE = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcde";
  private static final String DIGEST      = SIXTY_THREE + "f";

  @TempDir
  Path directory;

  @Test
  void anArchiveGoneWhenTheDetailsAreReadCostsOnlyTheDetails() {
    final JSONObject response = new JSONObject().put("result", "ok").put("fileName", "gone.zip");

    ServerControlPlane.addArchiveDetails(response, directory.resolve("gone.zip"));

    assertThat(response.getString("result")).isEqualTo("ok");
    assertThat(response.getString("fileName")).isEqualTo("gone.zip");
    assertThat(response.has("size")).isFalse();
    assertThat(response.has("sha256")).isFalse();
  }

  @Test
  void anArchiveWithoutADigestAnswersItsSizeAndNoDigest() throws Exception {
    final Path archive = Files.write(directory.resolve("old.zip"), new byte[] { 1, 2, 3 });
    final JSONObject response = new JSONObject();

    ServerControlPlane.addArchiveDetails(response, archive);

    assertThat(response.getLong("size")).isEqualTo(3L);
    assertThat(response.has("sha256")).isFalse();
  }

  /** The digest alone is what the first builds with this feature wrote, the line with the name is what sha256sum writes. */
  @ParameterizedTest
  @ValueSource(strings = { "%s", "%s\n", "%s\r\n", "%s  x.zip\n", "%s *x.zip\n", "%s  another-name.zip\n", "%s\tx.zip" })
  void aDigestFileIsReadWithOrWithoutAName(final String format) throws Exception {
    final Path archive = archiveWithDigestFile(format.formatted(DIGEST));
    assertThat(ServerControlPlane.readBackupDigest(archive)).isEqualTo(DIGEST);
  }

  @Test
  void anUpperCaseDigestIsAnsweredInLowerCase() throws Exception {
    final Path archive = archiveWithDigestFile(DIGEST.toUpperCase(Locale.ROOT) + "  x.zip\n");
    assertThat(ServerControlPlane.readBackupDigest(archive)).isEqualTo(DIGEST);
  }

  @ParameterizedTest
  @ValueSource(strings = { "", "\n", "0123456789abcdef", "SHA256 (x.zip) = " + DIGEST, " " + DIGEST, DIGEST + "0", DIGEST + "0  x.zip\n",
      DIGEST + "x.zip", "g" + SIXTY_THREE, SIXTY_THREE, SIXTY_THREE + "\n", SIXTY_THREE + "  x.zip\n", SIXTY_THREE + "\u00e9" })
  void anythingElseIsNoDigest(final String content) throws Exception {
    assertThat(ServerControlPlane.readBackupDigest(archiveWithDigestFile(content))).isNull();
  }

  /** Larger than any array: a reader that loads the file fails on it whatever the heap. */
  @ParameterizedTest
  @ValueSource(strings = { DIGEST + "  x.zip\n", "no digest" })
  void aHugeDigestFileIsNotReadWhole(final String start) throws Exception {
    final Path archive = archiveWithDigestFile(start);
    try (final RandomAccessFile file = new RandomAccessFile(directory.resolve("x.zip.sha256").toFile(), "rw")) {
      file.setLength(3L * 1024 * 1024 * 1024);
    }
    assertThat(ServerControlPlane.readBackupDigest(archive)).isEqualTo(start.startsWith(DIGEST) ? DIGEST : null);
  }

  private Path archiveWithDigestFile(final String content) throws IOException {
    final Path archive = Files.write(directory.resolve("x.zip"), new byte[] { 1, 2, 3 });
    Files.writeString(directory.resolve("x.zip.sha256"), content);
    return archive;
  }
}
