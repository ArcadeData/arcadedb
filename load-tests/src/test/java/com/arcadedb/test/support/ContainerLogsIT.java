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
package com.arcadedb.test.support;

import com.github.dockerjava.api.model.LogConfig;
import com.github.dockerjava.api.model.LogConfig.LoggingType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Reads the log of a real container whose log is over the size kept in a file (issue #16106).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class ContainerLogsIT {

  private static final int LINES = 2_000_000;

  @Test
  void aLogOverTheLimitIsReadWithoutItsMiddleInTheFile(@TempDir final Path directory) throws IOException {
    // 100 characters a line, about 200 MB in all
    final String script = "echo on-stderr >&2; echo first-line; yes $(printf '%099d' 7) | head -n " + LINES + "; echo last-line; sleep 600";
    try (final GenericContainer<?> container = new GenericContainer<>(ContainersTestTemplate.CLEANUP_IMAGE)
        .withCommand("sh", "-c", script)
        // Not the daemon's own driver: Docker Desktop keeps only the last megabytes of a log
        .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withLogConfig(new LogConfig(LoggingType.JSON_FILE, Map.of("max-size", "1g"))))
        .waitingFor(Wait.forLogMessage(".*last-line.*", 1).withStartupTimeout(Duration.ofMinutes(5)))) {
      container.start();

      assertThat(ContainerLogs.count(container, "first-line", "0000007", "last-line", "on-stderr", "absent"))
          .containsExactly(1, LINES, 1, 1, 0);

      final List<String> last = new ArrayList<>();
      ContainerLogs.forEachLastLine(container, 3, last::add);
      assertThat(last).hasSize(3).endsWith("last-line");

      final Path file = directory.resolve("container.log");
      ContainerLogs.writeTo(container, file);
      assertThat(Files.size(file)).isBetween((long) ContainerLogs.MAX_FILE_BYTES, ContainerLogs.MAX_FILE_BYTES + 100L);
      try (final Stream<String> lines = Files.lines(file)) {
        assertThat(lines.filter(line -> line.equals("first-line") || line.equals("last-line") || line.endsWith("bytes left out ...")))
            .hasSize(3);
      }
    }
  }
}
