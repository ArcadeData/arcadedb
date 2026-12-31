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
package com.arcadedb.server.ha.raft;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.log.LogManager;

import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.logging.Level;

/**
 * Whether this node can send a request to another server in the name of a user. The other server takes the name from this node, so the
 * user list this node authenticates against has to be the cluster's.
 * <p>
 * It is not while the node is out of the Raft configuration, since a node that left or was removed receives no entry any more. Nor
 * right after the node is added back: it is a member again as soon as it holds the new configuration, and the user list arrives
 * after it. Until then the answer stays a refusal, for at most {@code arcadedb.ha.securityConvergenceReadinessTimeout} from the moment
 * the node was first seen back, the bound the readiness of such a node has: a node whose user list never arrives has to work again.
 * <p>
 * A node added while running for the first time is held in the same way: until the list arrives it knows only the users of its own
 * directory.
 * <p>
 * A member that never left costs one read of the configuration and a few of volatile fields.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class ForwardingEligibility {
  static final String NOT_A_MEMBER = "this server is not a member of the Raft cluster's configuration any more (it left or was "
      + "removed). Send the request to a server of the cluster, or add this server back to it";
  static final String USERS_AWAITED = "this server was added to the cluster and has not received its user list yet. Retry "
      + "shortly, or send the request to another server of the cluster";

  private final BooleanSupplier     removed;
  private final RuntimeJoinDetector detector;
  private final LongSupplier        maxWaitMs;
  private final LongSupplier        nanoClock;

  /** Whether the node was out of the configuration, or added to it, and its user list is not confirmed yet. Written under the monitor. */
  private volatile boolean awaitingUsers;
  /** The latest {@link RuntimeJoinDetector#membershipChangeIndex()} a user list was awaited for. Written under the monitor. */
  private volatile long    lastChange = -1L;
  /** The user list counts only past a {@link RuntimeJoinDetector#membershipBoundary()} later than this. Guarded by the monitor. */
  private          long    boundaryBefore;
  /** Whether the node was seen back in the configuration, and since when. Guarded by the monitor. */
  private          boolean seenBack;
  private          long    seenBackAt;

  ForwardingEligibility(final BooleanSupplier removed, final RuntimeJoinDetector detector, final LongSupplier maxWaitMs) {
    this(removed, detector, maxWaitMs, System::nanoTime);
  }

  // @VisibleForTesting
  ForwardingEligibility(final BooleanSupplier removed, final RuntimeJoinDetector detector, final LongSupplier maxWaitMs,
      final LongSupplier nanoClock) {
    this.removed = removed;
    this.detector = detector;
    this.maxWaitMs = maxWaitMs;
    this.nanoClock = nanoClock;
  }

  /** Why the node cannot name a user to another server, or {@code null} when it can. */
  String refusal() {
    // Read before the membership: read after it, it could be the one of a configuration that added the node back in the meantime
    final long boundary = detector.membershipBoundary();
    if (removed.getAsBoolean()) {
      onRemoved(boundary);
      return NOT_A_MEMBER;
    }
    // Nobody may have looked while the node was out of the configuration: the configurations it applied tell that it was. The one that
    // took it out counts too, since the one that adds it back is in force before it is applied
    final long change = detector.membershipChangeIndex();
    if (change > lastChange)
      onMembershipChanged(change);
    return awaitingUsers && !isUserListConfirmed() ? USERS_AWAITED : null;
  }

  private synchronized void onRemoved(final long boundary) {
    // Once per removal: the boundary moves when the node applies the configuration that adds it back
    if (awaitingUsers && !seenBack)
      return;
    boundaryBefore = boundary;
    seenBack = false;
    awaitingUsers = true;
  }

  private synchronized void onMembershipChanged(final long change) {
    if (change <= lastChange)
      return;
    // A wait in course starts over: only the user list of the membership that follows this change counts, and it has the whole time
    boundaryBefore = awaitingUsers ? Math.max(boundaryBefore, change - 1) : change - 1;
    seenBack = false;
    awaitingUsers = true;
    // Last: a caller that sees it does not come here, and has to find the wait
    lastChange = change;
  }

  private synchronized boolean isUserListConfirmed() {
    if (!awaitingUsers)
      return true;

    if (!detector.usersInstalledSinceBoundaryMovedPast(boundaryBefore)) {
      final long now = nanoClock.getAsLong();
      if (!seenBack) {
        seenBack = true;
        seenBackAt = now;
      }
      final long waitMs = maxWaitMs.getAsLong();
      if (now - seenBackAt < TimeUnit.MILLISECONDS.toNanos(waitMs))
        return false;
      LogManager.instance().log(this, Level.WARNING,
          "This server was added to the cluster and did not receive its user list within %,d ms (%s): it forwards requests "
              + "again, with the users it knows", waitMs, GlobalConfiguration.HA_SECURITY_CONVERGENCE_READINESS_TIMEOUT.getKey());
    }
    awaitingUsers = false;
    return true;
  }
}
