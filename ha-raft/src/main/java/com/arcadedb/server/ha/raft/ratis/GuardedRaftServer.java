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
package com.arcadedb.server.ha.raft.ratis;

import com.arcadedb.log.LogManager;
import org.apache.ratis.conf.Parameters;
import org.apache.ratis.proto.RaftProtos.AppendEntriesRequestProto;
import org.apache.ratis.proto.RaftProtos.InstallSnapshotRequestProto;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.proto.RaftProtos.RaftRpcRequestProto;
import org.apache.ratis.proto.RaftProtos.ReadIndexRequestProto;
import org.apache.ratis.proto.RaftProtos.RequestVoteRequestProto;
import org.apache.ratis.proto.RaftProtos.StartLeaderElectionRequestProto;
import org.apache.ratis.proto.RaftProtos.TermIndexProto;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.raftlog.RaftLog;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.util.ProtoUtils;

import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.SocketAddress;
import java.util.logging.Level;

/**
 * The {@link RaftServer} the Raft gRPC services are handed instead of the real one: it behaves exactly like it, except
 * for three things it does on the inbound server RPCs that Apache Ratis does not do on its own.
 * <ul>
 * <li><b>A request addressed to another peer is refused</b> (issue #10016). Ratis routes an inbound server RPC by its
 * group alone and answers it under its own id, whoever the request was meant for. So when the address a node holds for
 * a peer leads somewhere else - a stopped container's host name that the resolver now answers with the asking node
 * itself, or with another member - the wrong node answers in the right peer's place. Against itself that is fatal: a
 * leader that receives its own {@code AppendEntries} recognises itself as the leader of the current term and steps
 * down, and a candidate that receives its own {@code RequestVote} grants it and counts itself among the OTHER peers'
 * votes, which trips the {@code !others.contains(selfId)} precondition of {@code RaftConfigurationImpl.hasMajority},
 * kills the election, and leaves the cluster with no leader for as long as the name keeps resolving that way. A node
 * that answers only for itself turns all of that into a failed RPC, which every caller already handles.</li>
 * <li><b>A {@code StartLeaderElection} first waits for the commit it was sent to campaign on</b> (issue #8533, see
 * {@link TransfereeCatchUp}).</li>
 * <li><b>An append of entries this node already committed is answered, not failed, when it names no previous entry</b>
 * (issue #16107, see {@link #withPreviousIfAlreadyCommitted}).</li>
 * </ul>
 * The hooks share one {@link Proxy} so the hot {@code appendEntriesAsync} path pays for one reflective dispatch, not
 * one per hook. A request with no target id - nothing Ratis itself sends - is let through, since there is nothing to
 * compare.
 * <p>
 * Wired in by {@link FixedGrpcFactory#newRaftServerRpc(RaftServer)}.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class GuardedRaftServer {

  /**
   * Key under which {@code RaftHAServer} puts its {@link MisdirectedRequestListener} into the Ratis
   * {@link Parameters}, where {@link FixedGrpcFactory} finds it.
   */
  public static final String MISDIRECTED_REQUEST_LISTENER_KEY = "arcadedb.raft.misdirectedRequestListener";

  /**
   * Told about every refused request, after the refusal is decided and before it is sent back. It runs on the gRPC
   * handler thread of the request, so it must not block: anything slow - resolving a name, closing a channel - belongs
   * on an executor of its own. Whatever it throws is logged and does not change the refusal.
   */
  @FunctionalInterface
  public interface MisdirectedRequestListener {
    /**
     * @param rpc         the Ratis method the request was refused on, e.g. {@code requestVote}
     * @param addressedTo the peer the request was meant for
     * @param requestor   the peer the request's header names as its sender, which is whatever the sender wrote there:
     *                    this node itself when the sender's address for {@code addressedTo} leads back to the sender,
     *                    or when a sender merely claims so (issue #10225), which a probe settles (issue #10299)
     * @param remote      the remote address of the connection the request arrived on, or {@code null} when gRPC did not
     *                    report one (see {@link RemoteAddressCallInterceptor}). Reported, never trusted: a local proxy
     *                    or a translating hop rewrites it (issue #10299)
     * @param callId      the call id of the request's header, which carries the nonce of a self-dial probe when the
     *                    request is one this node sent over its own channel to {@code addressedTo} (issue #10299)
     */
    void onMisdirectedRequest(String rpc, RaftPeerId addressedTo, RaftPeerId requestor, SocketAddress remote, long callId);
  }

  private GuardedRaftServer() {
  }

  /**
   * Returns a {@link RaftServer} that delegates every call to {@code server}, refusing inbound server RPCs addressed to
   * another peer and holding a {@code StartLeaderElection} back as {@link TransfereeCatchUp} describes.
   *
   * @param listener told about each refusal; {@code null} for none
   */
  public static RaftServer wrap(final RaftServer server, final MisdirectedRequestListener listener) {
    final InvocationHandler handler = (proxy, method, args) -> {
      // Every server RPC takes its request as the one argument, and nothing else a RaftServer exposes takes a request
      // proto, so the argument's type is what identifies the call - no method-name lookup on the hot path.
      if (args != null && args.length == 1) {
        final RaftRpcRequestProto header = serverRequestOf(args[0]);
        if (header != null) {
          refuseIfMisdirected(server, method.getName(), header, listener);
          if (args[0] instanceof StartLeaderElectionRequestProto request)
            TransfereeCatchUp.beforeStartLeaderElection(server, request);
          else if (args[0] instanceof AppendEntriesRequestProto request && !request.hasPreviousLog() && request.getEntriesCount() > 0)
            args[0] = withPreviousIfAlreadyCommitted(server, request);
        }
      }
      try {
        return method.invoke(server, args);
      } catch (final InvocationTargetException e) {
        throw e.getCause();
      }
    };
    return (RaftServer) Proxy.newProxyInstance(RaftServer.class.getClassLoader(), new Class<?>[] { RaftServer.class },
        handler);
  }

  /**
   * Throws {@link MisdirectedRaftRequestException} when {@code header} names a target peer other than
   * {@code server}. Every Ratis server RPC declares an {@link IOException}, so throwing it straight out of the
   * proxy reaches the gRPC service as itself, which sends it back to the sender - on the {@code appendEntries} stream
   * too, where a failed future would leave an out-of-order heartbeat with no reply at all.
   */
  static void refuseIfMisdirected(final RaftServer server, final String rpc, final RaftRpcRequestProto header,
      final MisdirectedRequestListener listener) throws MisdirectedRaftRequestException {
    final ByteString addressedTo = header.getReplyId();
    if (addressedTo.isEmpty())
      return;
    final RaftPeerId self = server.getId();
    if (addressedTo.equals(self.toByteString()))
      return;

    final RaftPeerId target = RaftPeerId.valueOf(addressedTo);
    final RaftPeerId requestor = header.getRequestorId().isEmpty() ? null : RaftPeerId.valueOf(header.getRequestorId());
    if (listener != null)
      try {
        listener.onMisdirectedRequest(rpc, target, requestor, RemoteAddressCallInterceptor.remoteAddress(), header.getCallId());
      } catch (final RuntimeException e) {
        LogManager.instance().log(GuardedRaftServer.class, Level.WARNING,
            "Error notifying a misdirected Raft %s addressed to %s: %s", rpc, target, e.toString());
      }
    throw new MisdirectedRaftRequestException(rpc, target, requestor, self);
  }

  /**
   * Breaks the loop between a leader anchored on the snapshot this node installed (issue #8459) and this node, once it is past that
   * snapshot (issue #16107).
   * <p>
   * An anchored leader sends the entries right after the snapshot without a previous entry, because it does not hold it. When it
   * sends them again - the replies to the first ones were lost with their stream - this node may have committed them and taken a
   * snapshot of its own. {@code ServerImplUtils.assertEntries} takes a missing previous entry only right after the LATEST snapshot,
   * so it throws, before {@code RaftServerImpl.checkInconsistentAppendEntries} can answer with the index this node really needs. The
   * leader takes the failure for a snapshot this node no longer holds and notifies an install; the answer is ALREADY_INSTALLED with
   * the old boundary, since a node's own checkpoint does not move the snapshot index of its Raft log, and the leader is anchored on it
   * again. Each round logs a stack trace on this node, and it goes on until the leader compacts its log further or this node restarts.
   * <p>
   * Naming the previous entry is enough: the request passes the assertion, and Ratis, under its own lock and after its own check of
   * the leader's term, answers INCONSISTENCY with the index after its last committed entry, which every leader version follows. The
   * term named here is never compared with the log: that answer comes first whenever the first entry is committed, and a commit
   * index only grows. An append whose first entry is not committed here is left alone, so a node that lost its Raft storage still
   * fails it and is still notified.
   */
  static AppendEntriesRequestProto withPreviousIfAlreadyCommitted(final RaftServer server, final AppendEntriesRequestProto request) {
    final LogEntryProto first = request.getEntries(0);
    if (first.getIndex() <= RaftLog.LEAST_VALID_LOG_INDEX)
      return request;
    try {
      final RaftGroupId groupId = ProtoUtils.toRaftGroupId(request.getServerRequest().getRaftGroupId());
      if (first.getIndex() > server.getDivision(groupId).getRaftLog().getLastCommittedIndex())
        return request;
    } catch (final Exception e) {
      LogManager.instance().log(GuardedRaftServer.class, Level.FINE,
          "Could not compare an append from index %d with the local log, passing it on as it is: %s", first.getIndex(), e.toString());
      return request;
    }
    return request.toBuilder()
        .setPreviousLog(TermIndexProto.newBuilder().setTerm(first.getTerm()).setIndex(first.getIndex() - 1)).build();
  }

  /**
   * The header of a Raft server-protocol request, or {@code null} for anything else - a client or admin request,
   * which is routed to the leader by a different rule, or a method that takes no request at all.
   */
  static RaftRpcRequestProto serverRequestOf(final Object argument) {
    if (argument instanceof AppendEntriesRequestProto request)
      return request.getServerRequest();
    if (argument instanceof RequestVoteRequestProto request)
      return request.getServerRequest();
    if (argument instanceof InstallSnapshotRequestProto request)
      return request.getServerRequest();
    if (argument instanceof StartLeaderElectionRequestProto request)
      return request.getServerRequest();
    if (argument instanceof ReadIndexRequestProto request)
      return request.getServerRequest();
    return null;
  }
}
