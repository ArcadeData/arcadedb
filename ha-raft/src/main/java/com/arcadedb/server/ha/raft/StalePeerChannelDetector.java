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

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Tells which of this node's outbound Raft channels were built for an address their peer no longer has (issue
 * #15637).
 * <p>
 * Ratis keeps one outbound gRPC client per peer for the life of the process. A leader uses it constantly, notices a
 * follower that stopped answering and rebuilds that one channel ({@link PeerChannelRecovery#resetPeerReplicationChannel},
 * issue #4696). A follower uses its channels only when it stands for election, so nothing notices that the peers it
 * would ask for a vote were recreated under new addresses - which is every peer restarted after it in a Kubernetes
 * rolling restart. Such a node receives everything and reaches nobody: handed the leadership by a targeted transfer
 * it raises its term, which deposes the leader, and then cannot collect a vote, while the higher term it answers
 * with keeps failing the elections of the nodes that could win.
 * <p>
 * The signal is the name itself: when none of the addresses a peer's host resolved to at the previous look is among
 * the ones it resolves to now, a channel built before the change points at an address that is gone. An answer that
 * still carries one of the previous addresses (several records, a rotating order) changes nothing, and neither does a
 * name that does not resolve. A node that leads is left to the leader's own recovery: its channels carry the
 * replication, and it rebuilds one only once the follower has actually stopped answering. It keeps what it saw
 * before it led, so the first look after it is deposed still catches a peer recreated meanwhile.
 * <p>
 * Not thread-safe: one caller at a time, which {@link RaftHAServer#refreshOutboundPeerChannels()} guarantees.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class StalePeerChannelDetector {
  private final PeerAddressAllowlistFilter.HostResolver resolver;
  /** Per peer id, the addresses its host resolved to the last time this node looked while it was not the leader. */
  private final Map<String, Set<String>>                seen = new HashMap<>();

  StalePeerChannelDetector() {
    this(InetAddress::getAllByName);
  }

  StalePeerChannelDetector(final PeerAddressAllowlistFilter.HostResolver resolver) {
    this.resolver = resolver;
  }

  /**
   * Resolves the host of every peer of {@code peers} but {@code localPeerId} and returns the peers whose addresses were
   * all replaced since the previous call. A peer seen for the first time is recorded and never returned, and a peer
   * that left {@code peers} is forgotten.
   *
   * @param leader whether this node leads: known peers are then neither compared nor refreshed
   */
  List<RaftPeerId> peersWithReplacedAddress(final Collection<RaftPeer> peers, final RaftPeerId localPeerId,
      final boolean leader) {
    final List<RaftPeerId> replaced = new ArrayList<>(0);
    final Set<String> current = new HashSet<>(peers.size() * 2);
    for (final RaftPeer peer : peers) {
      final RaftPeerId id = peer.getId();
      if (id.equals(localPeerId))
        continue;
      final String key = id.toString();
      current.add(key);
      final Set<String> previous = seen.get(key);
      if (leader && previous != null)
        continue;
      final Set<String> now = resolve(PeerEndpoints.extractHost(peer.getAddress()));
      if (now == null)
        continue; // no answer says nothing about the address the channel was built for
      seen.put(key, now);
      if (previous != null && disjoint(previous, now))
        replaced.add(id);
    }
    seen.keySet().retainAll(current);
    return replaced;
  }

  /** The addresses {@code peerId} resolved to at the last look, for the line that reports a rebuilt channel. */
  Set<String> addressesOf(final RaftPeerId peerId) {
    final Set<String> addresses = seen.get(peerId.toString());
    return addresses != null ? addresses : Set.of();
  }

  private Set<String> resolve(final String host) {
    if (host == null || host.isEmpty())
      return null;
    try {
      final InetAddress[] addresses = resolver.resolve(host);
      if (addresses == null || addresses.length == 0)
        return null;
      final Set<String> result = new HashSet<>(addresses.length * 2);
      for (final InetAddress address : addresses)
        result.add(address.getHostAddress());
      return result;
    } catch (final UnknownHostException e) {
      return null;
    }
  }

  private static boolean disjoint(final Set<String> previous, final Set<String> now) {
    for (final String address : now)
      if (previous.contains(address))
        return false;
    return true;
  }
}
