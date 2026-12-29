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
package com.arcadedb.mongo;

import com.arcadedb.server.network.PreAuthConnectionGate;
import de.bwaldvogel.mongo.wire.message.ClientRequest;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;

/**
 * Holds the permit of a connection of the MongoDB listener until it authenticates. It sits between the library's decoder,
 * which hands it complete requests, and the handler that runs them.
 * <p>
 * A connection starts as every other wire protocol's does: it takes a permit of the listener's gate when it opens, and is
 * closed when the pre-authentication deadline passes. Its first request moves it to the second gate, which counts the
 * connections that talk to the server without a login and closes one only when it stops sending requests: a driver monitors
 * the server over such a connection for as long as it lives. A login ends both, and takes this handler off the connection.
 * <p>
 * Every method but {@link #authenticated} runs on the event loop of the connection, and so does that one, called while a
 * request is served.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class MongoConnectionAdmission extends ChannelInboundHandlerAdapter {
  private final PreAuthConnectionGate newConnections;
  private final PreAuthConnectionGate idleConnections;
  private       PreAuthConnectionGate.Ticket ticket;
  private       boolean                      requestSeen;

  /**
   * @param newConnections  counts the connections that have not sent a request yet
   * @param idleConnections counts the ones that have, and have not authenticated
   */
  MongoConnectionAdmission(final PreAuthConnectionGate newConnections, final PreAuthConnectionGate idleConnections) {
    this.newConnections = newConnections;
    this.idleConnections = idleConnections;
  }

  @Override
  public void channelActive(final ChannelHandlerContext ctx) throws Exception {
    if (admit(ctx, newConnections))
      super.channelActive(ctx);
  }

  @Override
  public void channelRead(final ChannelHandlerContext ctx, final Object message) throws Exception {
    if (message instanceof ClientRequest) {
      if (ticket == null || ticket.isReleased())
        // refused, or closed by its gate: the close is on its way and nobody waits for a reply
        return;

      if (requestSeen)
        ticket.renew();
      else {
        requestSeen = true;
        final PreAuthConnectionGate.Ticket first = ticket;
        final boolean admitted = admit(ctx, idleConnections);
        first.release();
        if (!admitted)
          return;
      }
    }
    super.channelRead(ctx, message);
  }

  @Override
  public void channelInactive(final ChannelHandlerContext ctx) throws Exception {
    if (ticket != null)
      ticket.release();
    super.channelInactive(ctx);
  }

  /** Takes a permit of {@code gate} for the connection, or closes it when there is none. */
  private boolean admit(final ChannelHandlerContext ctx, final PreAuthConnectionGate gate) {
    final Channel channel = ctx.channel();
    ticket = gate.accept(channel.remoteAddress(), channel::close);
    if (ticket != null)
      return true;

    gate.logRefusal(this, channel.remoteAddress());
    channel.close();
    return false;
  }

  /**
   * The connection has logged in: it is not counted, and not closed for being idle, any more. Does nothing the second time,
   * or on a channel without this handler (a test's mock).
   */
  static void authenticated(final Channel channel) {
    final MongoConnectionAdmission admission = channel.pipeline().get(MongoConnectionAdmission.class);
    if (admission != null) {
      if (admission.ticket != null)
        admission.ticket.release();
      channel.pipeline().remove(admission);
    }
  }
}
