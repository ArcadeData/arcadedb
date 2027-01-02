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
package com.arcadedb.utility;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16310: the memory the machine or the container can give, read from copies of the files Linux answers with.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class ProcessMemoryTest {
  private static final long MB = 1024 * 1024;

  @TempDir
  Path root;

  @Test
  void theUsableHeapIsTheLowestOfTheTwo() {
    assertThat(ProcessMemory.usableHeapBytes(100, 50)).isEqualTo(50);
    assertThat(ProcessMemory.usableHeapBytes(50, 100)).isEqualTo(50);
    assertThat(ProcessMemory.usableHeapBytes(50, -1)).isEqualTo(50);
    assertThat(ProcessMemory.usableHeapBytes(Long.MAX_VALUE, 100)).isEqualTo(Long.MAX_VALUE);
    assertThat(ProcessMemory.usableHeapBytes()).isPositive().isLessThanOrEqualTo(Runtime.getRuntime().maxMemory());
  }

  @Test
  void onAMachineTheFileCacheIsAvailable() throws IOException {
    write("proc/meminfo", "MemTotal:  8388608 kB\nMemFree:  102400 kB\nMemAvailable:  4194304 kB\n");
    write("proc/self/cgroup", "0::/user.slice\n");
    final ProcessMemory.LinuxReader reader = new ProcessMemory.LinuxReader(root);
    assertThat(reader.availableBytes()).isEqualTo(4096 * MB);
    assertThat(reader.containerLimitBytes()).isEqualTo(-1);
  }

  @Test
  void theLimitOfAContainerOfVersion2() throws IOException {
    write("proc/meminfo", "MemAvailable:  4194304 kB\n");
    write("proc/self/cgroup", "0::/\n");
    write("sys/fs/cgroup/memory.max", 1024 * MB + "\n");
    write("sys/fs/cgroup/memory.current", 900 * MB + "\n");
    write("sys/fs/cgroup/memory.stat", "anon 1\ninactive_file " + 200 * MB + "\nactive_file " + 50 * MB + "\n");
    final ProcessMemory.LinuxReader reader = new ProcessMemory.LinuxReader(root);
    assertThat(reader.containerLimitBytes()).isEqualTo(1024 * MB);
    assertThat(reader.availableBytes()).isEqualTo((1024 - 900 + 250) * MB);
  }

  @Test
  void theLowestLimitOfTheHierarchyWins() throws IOException {
    write("proc/meminfo", "MemAvailable:  4194304 kB\n");
    write("proc/self/cgroup", "0::/pods/pod1/main\n");
    write("sys/fs/cgroup/pods/pod1/main/memory.max", "max\n");
    write("sys/fs/cgroup/pods/pod1/main/memory.current", 10 * MB + "\n");
    write("sys/fs/cgroup/pods/pod1/memory.max", 512 * MB + "\n");
    write("sys/fs/cgroup/pods/pod1/memory.current", 500 * MB + "\n");
    final ProcessMemory.LinuxReader reader = new ProcessMemory.LinuxReader(root);
    assertThat(reader.containerLimitBytes()).isEqualTo(512 * MB);
    assertThat(reader.availableBytes()).isEqualTo(12 * MB);
  }

  /** Inside a container the path of the group is the one of the host, which is not there. */
  @Test
  void theLimitOfAContainerOfVersion1() throws IOException {
    write("proc/meminfo", "MemAvailable:  4194304 kB\n");
    write("proc/self/cgroup", "5:cpu,cpuacct:/docker/abc\n4:memory:/docker/abc\n");
    write("sys/fs/cgroup/memory/memory.limit_in_bytes", 1024 * MB + "\n");
    write("sys/fs/cgroup/memory/memory.usage_in_bytes", 1000 * MB + "\n");
    write("sys/fs/cgroup/memory/memory.stat", "inactive_file 0\nactive_file 0\ntotal_inactive_file " + 100 * MB + "\ntotal_active_file 0\n");
    final ProcessMemory.LinuxReader reader = new ProcessMemory.LinuxReader(root);
    assertThat(reader.containerLimitBytes()).isEqualTo(1024 * MB);
    assertThat(reader.availableBytes()).isEqualTo(124 * MB);
  }

  @Test
  void theResidentMemoryLeavesTheFilesOut() throws IOException {
    write("proc/self/status", "Name:\tjava\nVmRSS:\t  900 kB\nRssAnon:\t  500 kB\nRssFile:\t  300 kB\nRssShmem:\t  100 kB\nVmSwap:\t  10 kB\n");
    assertThat(new ProcessMemory.LinuxReader(root).residentBytes()).isEqualTo(610 * 1024);
  }

  @Test
  void nothingToReadIsUnknown() {
    final ProcessMemory.LinuxReader reader = new ProcessMemory.LinuxReader(root);
    assertThat(reader.availableBytes()).isEqualTo(-1);
    assertThat(reader.containerLimitBytes()).isEqualTo(-1);
    assertThat(reader.residentBytes()).isEqualTo(-1);
  }

  private void write(final String file, final String content) throws IOException {
    final Path path = root.resolve(file);
    Files.createDirectories(path.getParent());
    Files.writeString(path, content);
  }
}
