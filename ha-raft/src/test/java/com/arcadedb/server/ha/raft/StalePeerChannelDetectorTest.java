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

import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link StalePeerChannelDetector} (issue #15637): a node that does not lead must learn that a peer was recreated
 * under a new address, because nothing else rebuilds the channel it would ask that peer for a vote on. The pod that a
 * Kubernetes rolling restart recreates first holds such a channel to every other pod, and a leadership transfer to it
 * then deposes the leader for a candidate that reaches nobody.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class StalePeerChannelDetectorTest {
  private static final RaftPeerId SELF = RaftPeerId.valueOf("pod-0_2434");
  private static final RaftPeerId B    = RaftPeerId.valueOf("pod-1_2434");
  private static final RaftPeerId C    = RaftPeerId.valueOf("pod-2_2434");

  private final Map<String, String[]>    dns      = new HashMap<>();
  private final StalePeerChannelDetector detector = new StalePeerChannelDetector(this::resolve);
  private final List<RaftPeer>           peers    = List.of(peer(SELF, "pod-0"), peer(B, "pod-1"), peer(C, "pod-2"));

  @Test
  void aPeerRecreatedUnderANewAddressIsReportedOnce() {
    dns.put("pod-1", new String[] { "10.244.0.11" });
    dns.put("pod-2", new String[] { "10.244.0.12" });
    assertThat(detector.peersWithReplacedAddress(peers, SELF, false)).as("the first look only records").isEmpty();

    dns.put("pod-2", new String[] { "10.244.0.30" });
    assertThat(detector.peersWithReplacedAddress(peers, SELF, false)).containsExactly(C);
    assertThat(detector.addressesOf(C)).containsExactly("10.244.0.30");
    assertThat(detector.peersWithReplacedAddress(peers, SELF, false)).as("the new address is the recorded one now").isEmpty();
  }

  @Test
  void anAnswerThatKeepsAPreviousAddressChangesNothing() {
    dns.put("pod-1", new String[] { "10.244.0.11", "10.244.0.21" });
    dns.put("pod-2", new String[] { "10.244.0.12" });
    detector.peersWithReplacedAddress(peers, SELF, false);

    dns.put("pod-1", new String[] { "10.244.0.21" });
    dns.put("pod-2", new String[] { "10.244.0.12", "10.244.0.13" });
    assertThat(detector.peersWithReplacedAddress(peers, SELF, false)).isEmpty();
  }

  @Test
  void aNameThatStopsResolvingKeepsWhatWasSeen() {
    dns.put("pod-1", new String[] { "10.244.0.11" });
    dns.put("pod-2", new String[] { "10.244.0.12" });
    detector.peersWithReplacedAddress(peers, SELF, false);

    dns.remove("pod-2");
    assertThat(detector.peersWithReplacedAddress(peers, SELF, false)).as("no answer is not a new address").isEmpty();

    dns.put("pod-2", new String[] { "10.244.0.30" });
    assertThat(detector.peersWithReplacedAddress(peers, SELF, false)).as("compared with the last answer it did give")
        .containsExactly(C);
  }

  /** The leader's channels carry the replication and have their own recovery: they are not rebuilt on a name change. */
  @Test
  void aLeaderRebuildsNothingAndCatchesUpOnceItNoLongerLeads() {
    dns.put("pod-1", new String[] { "10.244.0.11" });
    dns.put("pod-2", new String[] { "10.244.0.12" });
    detector.peersWithReplacedAddress(peers, SELF, false);

    dns.put("pod-2", new String[] { "10.244.0.30" });
    assertThat(detector.peersWithReplacedAddress(peers, SELF, true)).isEmpty();
    assertThat(detector.peersWithReplacedAddress(peers, SELF, false)).as("deposed: the peer recreated meanwhile is caught")
        .containsExactly(C);
  }

  @Test
  void aLeaderStillRecordsAPeerItHasNeverSeen() {
    dns.put("pod-1", new String[] { "10.244.0.11" });
    dns.put("pod-2", new String[] { "10.244.0.12" });
    assertThat(detector.peersWithReplacedAddress(peers, SELF, true)).isEmpty();

    dns.put("pod-1", new String[] { "10.244.0.31" });
    assertThat(detector.peersWithReplacedAddress(peers, SELF, false)).containsExactly(B);
  }

  @Test
  void aPeerThatLeftTheConfigurationIsForgotten() {
    dns.put("pod-1", new String[] { "10.244.0.11" });
    dns.put("pod-2", new String[] { "10.244.0.12" });
    detector.peersWithReplacedAddress(peers, SELF, false);

    detector.peersWithReplacedAddress(List.of(peer(SELF, "pod-0"), peer(B, "pod-1")), SELF, false);
    dns.put("pod-2", new String[] { "10.244.0.30" });
    assertThat(detector.peersWithReplacedAddress(peers, SELF, false)).as("it joined again: a first look, not a change")
        .isEmpty();
  }

  /** This node keeps no channel to itself, so its own name is never resolved. */
  @Test
  void theLocalPeerIsNeverLookedAt() {
    dns.put("pod-0", new String[] { "10.244.0.10" });
    dns.put("pod-1", new String[] { "10.244.0.11" });
    dns.put("pod-2", new String[] { "10.244.0.12" });
    detector.peersWithReplacedAddress(peers, SELF, false);

    dns.put("pod-0", new String[] { "10.244.0.40" });
    assertThat(detector.peersWithReplacedAddress(peers, SELF, false)).isEmpty();
  }

  private InetAddress[] resolve(final String host) throws UnknownHostException {
    final String[] addresses = dns.get(host);
    if (addresses == null)
      throw new UnknownHostException(host);
    final InetAddress[] resolved = new InetAddress[addresses.length];
    for (int i = 0; i < addresses.length; i++) {
      final String[] parts = addresses[i].split("\\.");
      final byte[] raw = new byte[4];
      for (int b = 0; b < 4; b++)
        raw[b] = (byte) Integer.parseInt(parts[b]);
      resolved[i] = InetAddress.getByAddress(host, raw);
    }
    return resolved;
  }

  private static RaftPeer peer(final RaftPeerId id, final String host) {
    return RaftPeer.newBuilder().setId(id).setAddress(host + ":2434").build();
  }
}
