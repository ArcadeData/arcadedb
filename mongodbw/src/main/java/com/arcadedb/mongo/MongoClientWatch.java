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

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.nio.AbstractNioChannel;
import io.netty.handler.ssl.SslHandler;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.util.function.BooleanSupplier;

/**
 * Tells a running command whether its client is still connected. The command runs on the Netty thread that would read its
 * connection, so nothing notices the client closing it until the command is over: that thread asks here instead, reading the
 * socket without blocking. A client waiting for its answer sends nothing, so the read finds nothing, or the end of the stream.
 * <p>
 * A client that did send something (the next request of one that pipelines) is evidently there: the one byte read is put back in
 * front of what Netty reads next, and the watch stops.
 * <p>
 * One instance serves one command, on the thread of its connection.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class MongoClientWatch implements BooleanSupplier {
  /** How often the socket is read: a command shorter than this never touches it. */
  private static final long INTERVAL_NANOS = 100_000_000L;

  private final Channel channel;
  private final SocketChannel            socket;
  private       long                     nextRead = System.nanoTime() + INTERVAL_NANOS;
  private       boolean                  gone;
  private       boolean                  stopped;

  private MongoClientWatch(final Channel channel, final SocketChannel socket) {
    this.channel = channel;
    this.socket = socket;
  }

  /**
   * The watch of {@code channel}, or {@code null} when it cannot be watched: no connection, another thread, another transport, or
   * a TLS one, whose bytes only its handler can read.
   */
  static MongoClientWatch of(final Channel channel) {
    if (channel == null || !channel.eventLoop().inEventLoop() || channel.pipeline().get(SslHandler.class) != null
        || !(channel.unsafe() instanceof AbstractNioChannel.NioUnsafe unsafe) || !(unsafe.ch() instanceof SocketChannel socket))
      return null;
    return new MongoClientWatch(channel, socket);
  }

  @Override
  public boolean getAsBoolean() {
    if (gone || stopped)
      return gone;
    final long now = System.nanoTime();
    if (now - nextRead < 0)
      return false;
    nextRead = now + INTERVAL_NANOS;
    try {
      final ByteBuffer probe = ByteBuffer.allocate(1);
      final int read = socket.read(probe);
      if (read < 0)
        gone = true;
      else if (read > 0) {
        stopped = true;
        channel.pipeline().addFirst(new PutBack(probe.array()));
      }
    } catch (final IOException e) {
      gone = true;
    }
    return gone;
  }

  /** Puts the bytes the watch read in front of the next ones of the connection, then leaves the pipeline. */
  private static final class PutBack extends ChannelInboundHandlerAdapter {
    private final byte[] bytes;

    private PutBack(final byte[] bytes) {
      this.bytes = bytes;
    }

    @Override
    public void channelRead(final ChannelHandlerContext context, final Object message) {
      if (message instanceof ByteBuf buffer) {
        context.fireChannelRead(Unpooled.wrappedBuffer(Unpooled.wrappedBuffer(bytes), buffer));
        context.pipeline().remove(this);
      } else
        context.fireChannelRead(message);
    }
  }
}
