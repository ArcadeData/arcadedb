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

import com.arcadedb.exception.ConfigurationException;

/**
 * Thrown by a targeted leadership transfer whose target this leader has no proof it reaches (issue #15637): the peer
 * has not answered a Raft RPC recently, has acknowledged nothing since this node became the leader, or is not a
 * follower of this leader at all.
 * <p>
 * Nothing was sent to Ratis: this node is still the leader and no write was refused. That is what sets it apart from
 * every other failed transfer, and why it is a type of its own: the same request is worth sending again moments later,
 * once the peer replicates. It stays a {@link ConfigurationException} so every caller that only reports a failed
 * transfer maps it exactly as before.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class LeadershipTransferTargetUnreachableException extends ConfigurationException {

  public LeadershipTransferTargetUnreachableException(final String targetPeerId) {
    super("Refusing to transfer leadership to " + targetPeerId + ": it is not a follower this leader has heard from "
        + "recently (no Raft RPC to it succeeded within the hand-off contact window, or it has acknowledged no entry since "
        + "this node became the leader), so it could not win the election the transfer starts. Nothing was changed and "
        + "this node is still the leader; retry once the peer replicates again");
  }

  private LeadershipTransferTargetUnreachableException(final String message, final Exception cause) {
    super(message, cause);
  }

  /**
   * The wait for the target was cut short by an interrupt of the calling thread, so nothing was learnt about the peer:
   * the refusal is the same (nothing sent, this node still leads, the request is worth sending again), but the message
   * must not blame a peer that may well be answering.
   */
  static LeadershipTransferTargetUnreachableException interrupted(final String targetPeerId,
      final InterruptedException cause) {
    return new LeadershipTransferTargetUnreachableException(
        "Refusing to transfer leadership to " + targetPeerId + ": the request was interrupted while this leader waited for "
            + "the peer to answer it, so it is not known whether the peer could win the election the transfer starts. "
            + "Nothing was changed and this node is still the leader; the request can be sent again", cause);
  }
}
