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
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The engine tests run in two Surefire JVMs side by side, in the same working directory: the cleanup of a crash test in one must not
 * delete the images a test in the other is opening (issue #15879).
 */
class CrashImagesTest extends TestHelper {
  /** Where the JVMs keep their images, and one that no JVM has: a process id is a positive number. */
  private static final Path ANOTHER_JVM = Path.of("target", "crash-images", "-1");

  @AfterEach
  void cleanUp() {
    CrashImages.deleteAll();
    FileUtils.deleteRecursively(ANOTHER_JVM.toFile());
  }

  @Test
  void deleteAllLeavesTheImagesOfAnotherJvm() throws IOException {
    final Path image = CrashImages.now(database);
    // The same directory level as ours: the test would prove nothing if the images moved elsewhere
    assertThat(image.toAbsolutePath()).startsWith(ANOTHER_JVM.toAbsolutePath().getParent());
    final Path theirs = Files.createFile(Files.createDirectories(ANOTHER_JVM.resolve("now-1")).resolve("schema.json"));

    CrashImages.deleteAll();

    assertThat(image).doesNotExist();
    assertThat(theirs).exists();
  }
}
