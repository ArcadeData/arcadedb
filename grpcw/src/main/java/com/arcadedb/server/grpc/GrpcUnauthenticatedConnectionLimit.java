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
package com.arcadedb.server.grpc;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.server.network.PreAuthConnectionGate;
import io.grpc.Attributes;
import io.grpc.Grpc;
import io.grpc.ServerCall;
import io.grpc.ServerTransportFilter;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.channel.Channel;
import io.grpc.netty.shaded.io.netty.channel.ChannelHandlerContext;
import io.grpc.netty.shaded.io.netty.channel.ChannelInboundHandlerAdapter;
import io.grpc.netty.shaded.io.netty.channel.EventLoop;
import io.grpc.netty.shaded.io.netty.channel.EventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.ServerChannel;
import io.grpc.netty.shaded.io.netty.channel.epoll.Epoll;
import io.grpc.netty.shaded.io.netty.channel.epoll.EpollEventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.epoll.EpollServerSocketChannel;
import io.grpc.netty.shaded.io.netty.channel.nio.NioEventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.socket.nio.NioServerSocketChannel;
import io.grpc.netty.shaded.io.netty.util.concurrent.DefaultThreadFactory;

import java.net.SocketAddress;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

/**
 * Limits the connections none of whose calls was authenticated yet, with the {@link PreAuthConnectionGate} of the other wire
 * protocols and its settings: how many there can be, and how long each may stay so. {@link GrpcUnauthenticatedCallLimit} is about
 * the calls, this class about what a connection holds whatever its calls are.
 * <p>
 * A connection is counted from the moment it is accepted, before TLS and HTTP/2, until {@link GrpcAuthInterceptor} authenticates
 * one of its calls. A health probe never authenticates, so its connection is closed like any other, but as gRPC closes one that
 * reached its age: the client is told, the calls it has open have {@link #CLOSE_GRACE_MS} to end, and it connects again at its
 * next call without seeing an error. It is counted until it is closed.
 * <p>
 * When there are as many as there can be, the gate closes one to admit the next. That one gets no time: it is told as well, and
 * closed at once, so that there are never more of them than the maximum.
 * <p>
 * gRPC offers nothing to refuse or close a connection with, so the connections are taken from the channel that accepts them. gRPC
 * wants the event loops together with that channel: they are of the kind and the number it would have used.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class GrpcUnauthenticatedConnectionLimit extends ServerTransportFilter implements AutoCloseable {
  /** What the open calls of a connection past its deadline have to end, before it is closed whatever they do. */
  private static final long CLOSE_GRACE_MS = 2_000L;

  private static final Attributes.Key<Connection> CONNECTION_KEY = Attributes.Key.create("arcadedb-connection");

  private final PreAuthConnectionGate      gate;
  private final boolean                    epoll   = Epoll.isAvailable();
  private final EventLoopGroup             acceptors;
  private final EventLoopGroup             workers;
  // The accepted connections gRPC has not announced yet. Its attributes name a connection by its addresses only
  private final Map<Endpoints, Connection> pending = new ConcurrentHashMap<>();

  private record Endpoints(SocketAddress local, SocketAddress remote) {
  }

  GrpcUnauthenticatedConnectionLimit(final ContextConfiguration configuration) {
    gate = new PreAuthConnectionGate("gRPC", configuration);
    acceptors = newEventLoops(1, "arcadedb-grpc-acceptor");
    workers = newEventLoops(0, "arcadedb-grpc-worker");
  }

  /** To call once the servers using this instance are stopped. */
  @Override
  public void close() {
    acceptors.shutdownGracefully(0, 0, TimeUnit.SECONDS);
    workers.shutdownGracefully(0, 0, TimeUnit.SECONDS);
  }

  /** Applies the limit to a server. The connections of all the servers it is applied to are counted together. */
  void install(final NettyServerBuilder builder) {
    builder.channelFactory(this::newServerChannel).bossEventLoopGroup(acceptors).workerEventLoopGroup(workers)
        .addTransportFilter(this);
  }

  /** Tells that {@code call} was authenticated: its connection is not limited any more. */
  static void authenticated(final ServerCall<?, ?> call) {
    final Connection connection = call.getAttributes().get(CONNECTION_KEY);
    if (connection != null)
      connection.authenticated();
  }

  PreAuthConnectionGate gate() {
    return gate;
  }

  /** Called when the client completed the HTTP/2 handshake, before any call of the connection. */
  @Override
  public Attributes transportReady(final Attributes attributes) {
    final Connection connection = pending.remove(
        new Endpoints(attributes.get(Grpc.TRANSPORT_ATTR_LOCAL_ADDR), attributes.get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR)));
    return connection == null ? attributes : attributes.toBuilder().set(CONNECTION_KEY, connection).build();
  }

  // 0 threads is the default number of Netty, as many as gRPC has. They start when they are needed
  private EventLoopGroup newEventLoops(final int threads, final String name) {
    final ThreadFactory factory = new DefaultThreadFactory(name, true);
    return epoll ? new EpollEventLoopGroup(threads, factory) : new NioEventLoopGroup(threads, factory);
  }

  private ServerChannel newServerChannel() {
    final ServerChannel channel = epoll ? new EpollServerSocketChannel() : new NioServerSocketChannel();
    // First, so ahead of the handler that sets an accepted connection up
    channel.pipeline().addFirst(new Acceptor());
    return channel;
  }

  /** Sees every connection the listening channel accepts, one at a time. */
  private final class Acceptor extends ChannelInboundHandlerAdapter {
    @Override
    public void channelRead(final ChannelHandlerContext context, final Object message) {
      if (message instanceof final Channel channel && !accept(channel))
        return;
      context.fireChannelRead(message);
    }

    private boolean accept(final Channel channel) {
      boolean accepted = false;
      try {
        final Connection connection = new Connection(channel);
        accepted = connection.takeTicket();
      } finally {
        // It belongs to no event loop yet, so there is nothing else to close it with
        if (!accepted)
          channel.unsafe().closeForcibly();
      }
      return accepted;
    }
  }

  private final class Connection {
    private final    Channel                      channel;
    // Both set before the channel is handed to its event loop, so before any call
    private          PreAuthConnectionGate.Ticket ticket;
    private          Endpoints                    endpoints;
    private volatile boolean                      authenticated;

    private Connection(final Channel channel) {
      this.channel = channel;
    }

    private boolean takeTicket() {
      final SocketAddress remote = channel.remoteAddress();
      final PreAuthConnectionGate.Ticket taken = gate.accept(remote, this::displace, this::expire);
      if (taken == null) {
        gate.logRefusal(GrpcUnauthenticatedConnectionLimit.this, remote);
        return false;
      }
      ticket = taken;

      endpoints = new Endpoints(channel.localAddress(), remote);
      pending.put(endpoints, this);
      channel.closeFuture().addListener(future -> forget());
      return true;
    }

    private void authenticated() {
      if (authenticated)
        return;
      authenticated = true;
      ticket.release();
    }

    /** Runs on the thread of the deadlines, so it only hands the work to the event loop of the connection. */
    private void expire() {
      onEventLoop(() -> {
        if (authenticated)
          return;
        // gRPC sends GOAWAY and closes once the open calls ended
        channel.close();
        channel.eventLoop().schedule(this::closeNow, CLOSE_GRACE_MS, TimeUnit.MILLISECONDS);
      });
    }

    /** Closes the connection because its ticket went to another one. Runs on the thread that accepts the connections. */
    private void displace() {
      onEventLoop(() -> {
        if (authenticated)
          return;
        // The GOAWAY tells the client which of its calls were not looked at, and it repeats those on a new connection by itself
        channel.close();
        closeNow();
      });
    }

    private void closeNow() {
      // A call authenticated in the meantime runs to its end, and no other one starts
      if (!authenticated && channel.isOpen())
        channel.unsafe().close(channel.unsafe().voidPromise());
    }

    /** The connection may be accepted and not registered yet: its registration is ahead of {@code task} on the event loop. */
    private void onEventLoop(final Runnable task) {
      final EventLoop eventLoop;
      try {
        eventLoop = channel.eventLoop();
      } catch (final IllegalStateException e) {
        // Not handed to an event loop, so nothing else closes it or gives the ticket back
        channel.unsafe().closeForcibly();
        forget();
        return;
      }
      try {
        eventLoop.execute(task);
      } catch (final RejectedExecutionException e) {
        // The event loops are being stopped, which closes the connection
      }
    }

    private void forget() {
      // Only this one: the same addresses may already be those of a new connection
      pending.remove(endpoints, this);
      ticket.release();
    }
  }
}
