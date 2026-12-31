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

import org.apache.ratis.proto.RaftProtos;
import org.apache.ratis.protocol.GroupInfoReply;
import org.apache.ratis.protocol.RaftPeerId;

/**
 * Reads the commit index a Ratis server reports for itself, without trusting the cache the commit infos come from (issue
 * #15393).
 * <p>
 * Every reply of a Ratis server carries {@code CommitInfoProto}s, which {@code RaftServerImpl} serves from a
 * {@code CommitInfoCache}: a map that keeps the larger of the old and the new figure of each peer, so it never decreases, and
 * that is fed with the commit infos of every append request, about every peer including the receiver itself. A figure left
 * over from a longer history (a Raft storage rebuilt, or restored from an older state, under a server that stayed up)
 * therefore outlives any single restart: the other nodes hand it back the moment the restarted one rejoins, and the server
 * reports a commit index its log never reached. Only restarting every node at the same time clears it.
 * <p>
 * A group-info reply carries beside the commit infos the {@code LogInfoProto} of the real log, read from the log at the time
 * of the request and not from the cache. That one is the authority here: the commit index of a leader is, by definition,
 * what its log has committed. The cached figure is kept only to tell the two apart, so the disagreement can be reported.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class LeaderCommitIndex {

  /** What a reading answers when the reply does not say. */
  static final long UNKNOWN = -1L;

  /**
   * What a group-info reply says about the commit index of its server.
   *
   * @param committed the commit index to rely on, or {@link #UNKNOWN}
   * @param cached    the figure of the commit infos, or {@link #UNKNOWN} when they carry none for the server
   */
  record Reading(long committed, long cached) {
    boolean isKnown() {
      return committed >= 0;
    }

    /**
     * Whether the cache of the server holds more than its log has committed. The reply is built cache first and log second,
     * and a log only moves forward, so an honest cache is never ahead of the log it is read against.
     */
    boolean cacheIsAhead() {
      return committed >= 0 && cached > committed;
    }
  }

  private LeaderCommitIndex() {
  }

  /**
   * The commit index {@code serverId} reports in {@code reply}: the commit index of its log when the reply carries it,
   * otherwise (the committed entry was purged) the index of its snapshot, which is then the commit index, otherwise
   * {@link #UNKNOWN}. The cached figure is trusted only when the reply carries no log information at all.
   */
  static Reading read(final GroupInfoReply reply, final RaftPeerId serverId) {
    final long reported = RaftHAServer.reportedCommitIndexOf(reply.getCommitInfos(), serverId);
    final long cached = reported == RaftHAServer.NO_COMMIT_INFO ? UNKNOWN : reported;

    final RaftProtos.LogInfoProto log = reply.getLogInfoProto();
    if (log != null) {
      if (log.hasCommitted())
        return new Reading(log.getCommitted().getIndex(), cached);

      // The log does not hold the entry it committed last any more: it was purged, and a log purges only what a snapshot
      // covers, while a snapshot covers only what is committed. So the commit index IS the snapshot index. The last entry
      // of the log is no stand-in for it: it can be one nobody has committed yet, and would count entries in flight as lag.
      if (log.hasLastSnapshot())
        return new Reading(log.getLastSnapshot().getIndex(), cached);
      // Neither the committed entry nor a snapshot: nothing proves a commit index, and the cache is the very figure in doubt.
      return new Reading(UNKNOWN, cached);
    }
    return new Reading(cached, cached);
  }

  /**
   * The ReadIndex {@code readIndex} answered by a server, bounded by {@code committedByTheLog}, what the log of that same
   * server has committed by now: a log only moves forward, so a ReadIndex that is not stale is never past it, and one that
   * is past it was taken from the cache of commit infos. {@code committedByTheLog < 0} (unknown) leaves it as it is.
   */
  static long boundReadIndex(final long readIndex, final long committedByTheLog) {
    if (committedByTheLog < 0)
      return readIndex;
    return Math.min(readIndex, committedByTheLog);
  }
}
