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

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15629: the size and digest in the answer of {@code trigger backup} never turn a finished backup into a failure.
 */
class ServerControlPlaneArchiveDetailsTest {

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
}
