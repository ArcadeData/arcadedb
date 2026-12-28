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

import org.apache.ratis.protocol.RaftPeerId;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * When a node can name a user to another server: not while it is out of the configuration, nor until the user list of the cluster has
 * reached it after it was added back.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ForwardingEligibilityTest {
  private static final RaftPeerId       SELF    = RaftPeerId.valueOf("self");
  private static final RaftPeerId       OTHER   = RaftPeerId.valueOf("other");
  private static final List<RaftPeerId> WITH    = List.of(SELF, OTHER);
  private static final List<RaftPeerId> WITHOUT = List.of(OTHER);
  private static final long             WAIT_MS = 1_000L;

  private final AtomicBoolean         removed     = new AtomicBoolean();
  private final AtomicLong            clock       = new AtomicLong(-5L);
  private final AtomicLong            maxWait     = new AtomicLong(WAIT_MS);
  private final RuntimeJoinDetector   detector    = new RuntimeJoinDetector();
  private final ForwardingEligibility eligibility = new ForwardingEligibility(removed::get, detector, maxWait::get, clock::get);

  @Test
  void aMemberThatNeverLeftIsNotHeld() {
    assertThat(eligibility.refusal()).isNull();
    detector.onConfiguration(SELF, WITH, List.of(), 1);
    detector.onConfiguration(SELF, WITH, List.of(), 7);
    assertThat(eligibility.refusal()).isNull();
  }

  @Test
  void aNodeAddedWhileNobodyLookedIsHeld() {
    detector.onConfiguration(SELF, WITH, List.of(), 1);
    detector.onSecurityDocumentInstalled(RuntimeJoinDetector.USERS, 5);
    assertThat(eligibility.refusal()).isNull();

    // Removed and added back between two looks
    detector.onConfiguration(SELF, WITHOUT, List.of(), 10);
    detector.onConfiguration(SELF, WITH, WITHOUT, 20);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.USERS_AWAITED);
    detector.onSecurityDocumentInstalled(RuntimeJoinDetector.USERS, 21);
    assertThat(eligibility.refusal()).isNull();

    detector.onConfiguration(SELF, WITH, WITHOUT, 30);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.USERS_AWAITED);
    clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(WAIT_MS));
    assertThat(eligibility.refusal()).isNull();
    assertThat(eligibility.refusal()).as("once per join").isNull();
  }

  @Test
  void aNodeInForceAgainBeforeTheConfigurationIsAppliedIsHeld() {
    detector.onSecurityDocumentInstalled(RuntimeJoinDetector.USERS, 5);
    // Nobody looked while it was out, and the configuration that adds it back is not applied yet
    detector.onConfiguration(SELF, WITHOUT, List.of(), 10);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.USERS_AWAITED);
    detector.onSecurityDocumentInstalled(RuntimeJoinDetector.USERS, 12);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.USERS_AWAITED);
    detector.onConfiguration(SELF, WITH, WITHOUT, 20);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.USERS_AWAITED);
    detector.onSecurityDocumentInstalled(RuntimeJoinDetector.USERS, 21);
    assertThat(eligibility.refusal()).isNull();
  }

  @Test
  void anotherJoinStartsTheWaitOver() {
    detector.onConfiguration(SELF, WITH, WITHOUT, 20);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.USERS_AWAITED);
    clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(WAIT_MS) - 1);
    detector.onConfiguration(SELF, WITHOUT, List.of(), 25);
    detector.onConfiguration(SELF, WITH, WITHOUT, 30);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.USERS_AWAITED);
    clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(WAIT_MS) - 1);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.USERS_AWAITED);
    clock.incrementAndGet();
    assertThat(eligibility.refusal()).isNull();
  }

  @Test
  void aLateLookAtTheMembershipDoesNotHoldANodeThatIsBack() {
    // The node is added back and receives its user list right after the look that found it out of the configuration
    final ForwardingEligibility late = new ForwardingEligibility(() -> {
      if (detector.joinIndex() >= 0)
        return false;
      detector.onConfiguration(SELF, WITH, WITHOUT, 20);
      detector.onSecurityDocumentInstalled(RuntimeJoinDetector.USERS, 22);
      return true;
    }, detector, maxWait::get, clock::get);

    assertThat(late.refusal()).isEqualTo(ForwardingEligibility.NOT_A_MEMBER);
    assertThat(late.refusal()).isNull();
  }

  @Test
  void aUserListInstalledBeforeASnapshotInstallDoesNotCount() {
    detector.onSecurityDocumentInstalled(RuntimeJoinDetector.USERS, 100);
    removed.set(true);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.NOT_A_MEMBER);
    removed.set(false);
    detector.onSnapshotInstalledFromLeader(50);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.USERS_AWAITED);
    detector.onSecurityDocumentsMatchedLeader(50);
    assertThat(eligibility.refusal()).isNull();
  }

  @Test
  void aNodeAddedBackIsHeldUntilTheUserListOfTheNewMembershipArrives() {
    detector.onConfiguration(SELF, WITH, List.of(), 1);
    detector.onSecurityDocumentInstalled(RuntimeJoinDetector.USERS, 5);
    removed.set(true);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.NOT_A_MEMBER);

    // The configuration is in force before the entry that carries it is applied
    removed.set(false);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.USERS_AWAITED);

    // A user list that precedes the new membership is not the current one
    detector.onSecurityDocumentInstalled(RuntimeJoinDetector.USERS, 8);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.USERS_AWAITED);
    detector.onConfiguration(SELF, WITH, WITHOUT, 20);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.USERS_AWAITED);
    detector.onSecurityDocumentInstalled(RuntimeJoinDetector.GROUPS, 21);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.USERS_AWAITED);

    detector.onSecurityDocumentInstalled(RuntimeJoinDetector.USERS, 22);
    assertThat(eligibility.refusal()).isNull();
  }

  @Test
  void aSecondRemovalHoldsTheNodeAgain() {
    removeAndAddBack(20);
    detector.onSecurityDocumentInstalled(RuntimeJoinDetector.USERS, 22);
    assertThat(eligibility.refusal()).isNull();

    removed.set(true);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.NOT_A_MEMBER);
    removed.set(false);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.USERS_AWAITED);
    detector.onConfiguration(SELF, WITH, WITHOUT, 30);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.USERS_AWAITED);
    detector.onSecurityDocumentInstalled(RuntimeJoinDetector.USERS, 31);
    assertThat(eligibility.refusal()).isNull();
  }

  @Test
  void aRemovalWhileTheUserListIsAwaitedStartsOver() {
    removeAndAddBack(20);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.USERS_AWAITED);

    removed.set(true);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.NOT_A_MEMBER);
    detector.onSecurityDocumentInstalled(RuntimeJoinDetector.USERS, 22);
    removed.set(false);
    assertThat(eligibility.refusal()).as("the list is of the previous membership").isEqualTo(ForwardingEligibility.USERS_AWAITED);
  }

  @Test
  void aNodeAddedBackBySnapshotIsReleasedByTheMatchWithTheLeader() {
    removed.set(true);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.NOT_A_MEMBER);
    removed.set(false);
    detector.onSnapshotInstalledFromLeader(50);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.USERS_AWAITED);
    detector.onSecurityDocumentsMatchedLeader(50);
    assertThat(eligibility.refusal()).isNull();
  }

  @Test
  void theHoldIsBounded() {
    removeAndAddBack(20);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.USERS_AWAITED);
    clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(WAIT_MS) - 1);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.USERS_AWAITED);
    clock.incrementAndGet();
    assertThat(eligibility.refusal()).isNull();
    assertThat(eligibility.refusal()).isNull();
  }

  @Test
  void aWaitOfZeroDisablesTheHoldOnlyForAMember() {
    maxWait.set(0);
    removed.set(true);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.NOT_A_MEMBER);
    removed.set(false);
    assertThat(eligibility.refusal()).isNull();
  }

  private void removeAndAddBack(final long index) {
    removed.set(true);
    assertThat(eligibility.refusal()).isEqualTo(ForwardingEligibility.NOT_A_MEMBER);
    removed.set(false);
    detector.onConfiguration(SELF, WITH, WITHOUT, index);
  }
}
