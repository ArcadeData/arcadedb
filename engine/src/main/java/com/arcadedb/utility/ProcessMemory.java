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

import com.sun.management.OperatingSystemMXBean;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * The memory the machine, or the container, can really give to this process (issue #16310). {@code -Xmx} is only a promise: when it is
 * larger than this, the kernel ends the process before the heap reaches any limit the JVM knows of.
 * <p>
 * Two figures, for two uses. {@link #totalBytes()} does not move while the process runs, so the automatic limits are computed from it:
 * the same machine gives the same defaults at every start. {@link #availableBytes()} is what is left right now, for a warning or for the
 * reaction to a memory pressure.
 * <p>
 * The memory the kernel uses to cache files counts as available, because it gives it back on demand. {@code getFreeMemorySize()} of the
 * JVM does not count it, so on Linux it answers "almost nothing" on every machine that has been up for a while, and in a container right
 * after a scan. That is why Linux is read from {@code /proc} and from the control groups. macOS offers no equivalent: there the available
 * memory is unknown.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class ProcessMemory {
  private static final String  OS_NAME   = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
  private static final boolean LINUX     = OS_NAME.contains("linux");
  private static final boolean WINDOWS   = OS_NAME.contains("windows");
  // A control group with no limit answers "max" (v2) or a number close to Long.MAX_VALUE (v1)
  private static final long    UNLIMITED = 1L << 60;

  private static final LinuxReader LINUX_READER = LINUX ? new LinuxReader(Path.of("/")) : null;
  private static final long        TOTAL_BYTES  = readTotalBytes();

  private ProcessMemory() {
  }

  /** The memory of the machine, or the limit of the container when it is lower; -1 when unknown. */
  public static long totalBytes() {
    return TOTAL_BYTES;
  }

  /** The memory this process can still take before the kernel runs out of it or the container reaches its limit; -1 when unknown. */
  public static long availableBytes() {
    if (LINUX_READER != null)
      return LINUX_READER.availableBytes();
    if (WINDOWS)
      try {
        final OperatingSystemMXBean os = operatingSystem();
        return os != null ? os.getFreeMemorySize() : -1L;
      } catch (final RuntimeException | LinkageError e) {
        return -1L;
      }
    return -1L;
  }

  /**
   * The memory the system has really given to this process, files left out; -1 when unknown. A heap commits memory long before it writes
   * it, and memory never written takes nothing.
   */
  public static long residentBytes() {
    return LINUX_READER != null ? LINUX_READER.residentBytes() : -1L;
  }

  /**
   * The heap the automatic limits are computed from: {@code -Xmx}, or the memory of the machine or container when that is lower.
   * {@link Long#MAX_VALUE} when the JVM reports no maximum, as {@link Runtime#maxMemory()} answers it.
   */
  public static long usableHeapBytes() {
    return usableHeapBytes(Runtime.getRuntime().maxMemory(), TOTAL_BYTES);
  }

  static long usableHeapBytes(final long maxHeap, final long total) {
    return maxHeap == Long.MAX_VALUE || total <= 0 ? maxHeap : Math.min(maxHeap, total);
  }

  private static long readTotalBytes() {
    long total = -1L;
    try {
      final OperatingSystemMXBean os = operatingSystem();
      if (os != null)
        total = os.getTotalMemorySize();
    } catch (final RuntimeException | LinkageError e) {
      // A JVM WITHOUT THE BEAN: UNKNOWN
    }
    final long limit = LINUX_READER != null ? LINUX_READER.containerLimitBytes() : -1L;
    if (limit > 0)
      total = total > 0 ? Math.min(total, limit) : limit;
    return total > 0 ? total : -1L;
  }

  private static OperatingSystemMXBean operatingSystem() {
    return ManagementFactory.getOperatingSystemMXBean() instanceof OperatingSystemMXBean os ? os : null;
  }

  /** Reads {@code /proc/meminfo} and the memory control groups of the process, version 1 or 2. The root is a parameter for the tests. */
  static final class LinuxReader {
    /** One control group with a memory limit the process counts against: its own or one of its ancestors. */
    private record Group(Path limit, Path usage, Path stat) {
    }

    private final Path        memInfo;
    private final Path        status;
    private final List<Group> groups = new ArrayList<>(2);

    LinuxReader(final Path root) {
      memInfo = root.resolve("proc/meminfo");
      status = root.resolve("proc/self/status");
      final Path mount = root.resolve("sys/fs/cgroup");
      final String membership = read(root.resolve("proc/self/cgroup"));
      if (membership == null)
        return;
      for (final String line : membership.split("\n")) {
        // hierarchy-id:controllers:path
        final String[] parts = line.split(":", 3);
        if (parts.length < 3)
          continue;
        if (parts[1].isEmpty())
          addGroups(mount, parts[2], "memory.max", "memory.current");
        else if (List.of(parts[1].split(",")).contains("memory"))
          addGroups(mount.resolve("memory"), parts[2], "memory.limit_in_bytes", "memory.usage_in_bytes");
      }
    }

    /** The group at {@code path} and its ancestors: any of the limits can end the process. Inside a container the path may not exist. */
    private void addGroups(final Path mount, final String path, final String limitFile, final String usageFile) {
      Path directory = mount.resolve(path.startsWith("/") ? path.substring(1) : path).normalize();
      if (!directory.startsWith(mount))
        directory = mount;
      while (true) {
        final Path limit = directory.resolve(limitFile);
        if (Files.isReadable(limit))
          groups.add(new Group(limit, directory.resolve(usageFile), directory.resolve("memory.stat")));
        if (directory.equals(mount))
          return;
        directory = directory.getParent();
      }
    }

    long containerLimitBytes() {
      long lowest = -1L;
      for (final Group group : groups) {
        final long limit = number(read(group.limit));
        if (limit > 0 && limit < UNLIMITED && (lowest < 0 || limit < lowest))
          lowest = limit;
      }
      return lowest;
    }

    long residentBytes() {
      final String text = read(status);
      final long anonymous = text != null ? field(text, "RssAnon:") : -1L;
      if (anonymous < 0)
        return -1L;
      // THE SWAPPED AND THE HUGE PAGES BELONG TO THE PROCESS TOO, AND ARE NOT AMONG THE RESIDENT ONES
      return (anonymous + Math.max(0L, field(text, "RssShmem:")) + Math.max(0L, field(text, "VmSwap:")) + Math.max(0L,
          field(text, "HugetlbPages:"))) * 1024L;
    }

    long availableBytes() {
      long available = -1L;
      final String info = read(memInfo);
      if (info != null) {
        final long kilobytes = field(info, "MemAvailable:");
        if (kilobytes >= 0)
          available = kilobytes * 1024L;
      }
      for (final Group group : groups) {
        final long limit = number(read(group.limit));
        if (limit <= 0 || limit >= UNLIMITED)
          continue;
        final long usage = number(read(group.usage));
        if (usage < 0)
          continue;
        final long left = Math.max(0L, limit - usage + reclaimableBytes(read(group.stat)));
        available = available < 0 ? left : Math.min(available, left);
      }
      return available;
    }

    /** The file pages of the group. The shared memory a collector may keep the heap in is on the anonymous lists, so it is not here. */
    private static long reclaimableBytes(final String stat) {
      if (stat == null)
        return 0L;
      // VERSION 1 ANSWERS BOTH THE GROUP'S OWN FIGURES AND, WITH THE PREFIX, THOSE OF THE WHOLE HIERARCHY THE LIMIT IS CHARGED WITH
      final long inactive = Math.max(field(stat, "total_inactive_file "), field(stat, "inactive_file "));
      final long active = Math.max(field(stat, "total_active_file "), field(stat, "active_file "));
      return Math.max(0L, inactive) + Math.max(0L, active);
    }

    /** The number after {@code name} at the start of a line, or -1. */
    private static long field(final String text, final String name) {
      for (int at = text.indexOf(name); at > -1; at = text.indexOf(name, at + 1))
        if (at == 0 || text.charAt(at - 1) == '\n') {
          int i = at + name.length();
          while (i < text.length() && Character.isWhitespace(text.charAt(i)))
            ++i;
          final int begin = i;
          while (i < text.length() && Character.isDigit(text.charAt(i)))
            ++i;
          return i > begin ? number(text.substring(begin, i)) : -1L;
        }
      return -1L;
    }

    private static long number(final String text) {
      if (text == null)
        return -1L;
      try {
        return Long.parseLong(text.trim());
      } catch (final NumberFormatException e) {
        // "max": NO LIMIT
        return -1L;
      }
    }

    private static String read(final Path file) {
      try {
        return new String(Files.readAllBytes(file), StandardCharsets.US_ASCII);
      } catch (final IOException | RuntimeException e) {
        return null;
      }
    }
  }
}
