/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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
package com.arcadedb.server.ha.raft;

import com.arcadedb.log.LogManager;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.raftlog.RaftLog;
import org.apache.ratis.server.raftlog.RaftLogIndex;
import org.apache.ratis.server.raftlog.segmented.LogSegmentPath;
import org.apache.ratis.server.raftlog.segmented.SegmentedRaftLog;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.util.AwaitToRun;

import java.lang.reflect.Field;
import java.lang.reflect.InaccessibleObjectException;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Makes the closed Raft log segments a restarted node loaded from disk evictable from the log entry cache (issue #15490).
 * <p>
 * Ratis only evicts the decoded entries of a closed segment whose last index is at or below the log worker's
 * {@code safeCacheEvictIndex}. Apache Ratis 3.3.1 {@code SegmentedRaftLog.openImpl} seeds it with the SMALLER of the last
 * index of the closed segments and the snapshot index, although the field documents the larger one. After a restart that
 * took no snapshot on the way down (a kill, a crash, an out-of-memory error), every closed segment past the snapshot is
 * therefore pinned in the cache until the open segment next rolls. The replay of the log tail reads each of them, each
 * miss decodes the whole segment, and none of them can be dropped: a node with ten 64MB segments past its snapshot put
 * 639MB of decoded entries on a 1GB heap, whatever {@code arcadedb.ha.logCacheSize} said, and ran out of memory.
 * <p>
 * A segment file named {@code log_<start>-<end>} is closed and fully written (Ratis renames the in-progress file only
 * once it has flushed it), which is exactly what {@code safeCacheEvictIndex} stands for, so it is raised here to the end
 * of the last such file (never past the commit index, which a truncation cannot go below), and the eviction thread is woken to trim what the replay may have loaded already. Evicting only
 * drops a copy of entries that stay on disk: a later read decodes the segment again.
 * <p>
 * The fields are private, so they are read reflectively. A Ratis build without them (an upgrade that renamed them, or a
 * native image that did not register them) disables this once, at WARNING, and the log behaves exactly as before.
 * Remove this class once the Ratis dependency seeds the index with the larger of the two.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
final class RaftLogReplayCacheRelease {

  private static final String            WORKER_FIELD_NAME = "fileLogWorker";
  private static final String            INDEX_FIELD_NAME  = "safeCacheEvictIndex";
  private static final Pattern           CLOSED_SEGMENT    = Pattern.compile("log_(\\d+)-(\\d+)");
  private static final Consumer<Object>  NO_LOG            = ignored -> {
  };

  private static volatile Field   workerField;
  private static volatile Field   indexField;
  private static volatile boolean fieldsUnavailable;

  private RaftLogReplayCacheRelease() {
  }

  /**
   * Releases the closed segments of the log of every division of {@code server}. Called right after the server started,
   * which is when each log was opened from disk. Never throws: a division that cannot be read is skipped.
   */
  static void releaseClosedSegmentsLoadedOnOpen(final RaftServer server) {
    if (server == null)
      return;
    final Iterable<RaftGroupId> groupIds;
    try {
      groupIds = server.getGroupIds();
    } catch (final Throwable t) {
      LogManager.instance().log(RaftLogReplayCacheRelease.class, Level.FINE, "Cannot list the Ratis groups after start: %s",
          t.toString());
      return;
    }
    for (final RaftGroupId groupId : groupIds) {
      try {
        final RaftServer.Division division = server.getDivision(groupId);
        releaseClosedSegments(division.getRaftLog(), division.getRaftStorage());
      } catch (final Throwable t) {
        LogManager.instance().log(RaftLogReplayCacheRelease.class, Level.FINE,
            "Cannot release the cached Raft log segments of group %s: %s", groupId, t.toString());
      }
    }
  }

  /**
   * Raises the safe cache-eviction index of {@code log} to the last index of the closed segment files in {@code storage},
   * at most to the commit index of {@code log}, and wakes its eviction thread.
   *
   * @return the safe cache-eviction index after the call, or -1 when {@code log} is not a {@link SegmentedRaftLog} or the
   * index cannot be read
   */
  static long releaseClosedSegments(final RaftLog log, final RaftStorage storage) throws Exception {
    final RaftLogIndex safeEvictIndex = safeCacheEvictIndexOf(log);
    if (safeEvictIndex == null)
      return -1L;

    // never past the commit index: the file scan does not run on the log worker, so a truncation between the scan and the
    // update could leave a stale end that covers replacement entries whose closed file does not exist yet. A truncation
    // only removes uncommitted entries, and the replay reads only committed ones, so the clamp costs the fix nothing
    final long closedEnd = Math.min(lastIndexOfClosedSegmentFiles(storage), log.getLastCommittedIndex());
    if (safeEvictIndex.updateToMax(closedEnd, NO_LOG)) {
      HALog.log(RaftLogReplayCacheRelease.class, HALog.DETAILED,
          "Raft log %s: closed segments up to index %d made evictable from the entry cache (issue #15490)", log, closedEnd);
      final AwaitToRun eviction = RaftLogCacheEviction.evictionOf(log);
      if (eviction != null)
        eviction.signal();
    }
    return safeEvictIndex.get();
  }

  /** The last index of the closed segment files of {@code storage}, or -1 when it has none. */
  static long lastIndexOfClosedSegmentFiles(final RaftStorage storage) throws Exception {
    long last = RaftLog.INVALID_LOG_INDEX;
    for (final LogSegmentPath path : LogSegmentPath.getLogSegmentPaths(storage)) {
      final Matcher matcher = CLOSED_SEGMENT.matcher(path.getPath().getFileName().toString());
      if (matcher.matches())
        last = Math.max(last, Long.parseLong(matcher.group(2)));
    }
    return last;
  }

  /** Visible for tests: the safe cache-eviction index of {@code log}, or null when it cannot be read. */
  @SuppressWarnings("PMD.AvoidAccessibilityAlteration") // the two Ratis fields are private and have no accessor (see the class doc)
  static RaftLogIndex safeCacheEvictIndexOf(final RaftLog log) {
    if (!(log instanceof SegmentedRaftLog) || fieldsUnavailable)
      return null;
    try {
      Field worker = workerField;
      Field index = indexField;
      if (worker == null || index == null) {
        worker = SegmentedRaftLog.class.getDeclaredField(WORKER_FIELD_NAME);
        worker.setAccessible(true);
        index = worker.getType().getDeclaredField(INDEX_FIELD_NAME);
        index.setAccessible(true);
        workerField = worker;
        indexField = index;
      }
      final Object workerInstance = worker.get(log);
      return workerInstance != null && index.get(workerInstance) instanceof RaftLogIndex raftLogIndex ? raftLogIndex : null;
    } catch (final ReflectiveOperationException | InaccessibleObjectException | SecurityException e) {
      fieldsUnavailable = true;
      LogManager.instance().log(RaftLogReplayCacheRelease.class, Level.WARNING,
          "Cannot read the Raft log safe cache-eviction index (%s): a restarted node may cache every closed log segment past "
              + "its snapshot while it replays them, beyond arcadedb.ha.logCacheSize (issue #15490)", e.toString());
      return null;
    }
  }
}
