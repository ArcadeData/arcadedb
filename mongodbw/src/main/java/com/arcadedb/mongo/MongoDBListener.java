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
import de.bwaldvogel.mongo.MongoBackend;
import de.bwaldvogel.mongo.MongoServer;
import de.bwaldvogel.mongo.MongoThreadFactory;
import de.bwaldvogel.mongo.wire.MongoDatabaseHandler;
import de.bwaldvogel.mongo.wire.MongoExceptionHandler;
import de.bwaldvogel.mongo.wire.MongoWireMessageEncoder;
import de.bwaldvogel.mongo.wire.MongoWireProtocolHandler;
import de.bwaldvogel.mongo.wire.MongoWireReplyEncoder;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;

import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

/**
 * Listens for MongoDB clients on one local address. It does what the library's {@link MongoServer} does, with the library's own
 * handlers, plus {@link MongoConnectionAdmission} on each connection: {@link MongoServer} builds the pipeline itself and has no
 * place for another handler. The pipeline is the one of mongo-java-server 1.47.0: compare it when the library is upgraded.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class MongoDBListener {
  private static final int BACKLOG                  = 100;
  private static final int SHUTDOWN_TIMEOUT_SECONDS = 5;

  private final    MongoBackend          backend;
  private final    PreAuthConnectionGate newConnections;
  private final    PreAuthConnectionGate idleConnections;
  private          EventLoopGroup        acceptGroup;
  private          EventLoopGroup        workerGroup;
  private volatile Channel               serverChannel;

  /** The gates are the ones of the whole service: a listener on another address of the host shares them. */
  MongoDBListener(final MongoBackend backend, final PreAuthConnectionGate newConnections,
      final PreAuthConnectionGate idleConnections) {
    this.backend = backend;
    this.newConnections = newConnections;
    this.idleConnections = idleConnections;
  }

  /** Starts listening. When it fails nothing is left running. */
  void bind(final String host, final int port) {
    // one thread accepts: an event loop group uses one per listening socket, whatever its size
    acceptGroup = new NioEventLoopGroup(1, new MongoThreadFactory("mongo-server-boss"));
    try {
      workerGroup = new NioEventLoopGroup(0, new MongoThreadFactory("mongo-server-worker"));
      final ChannelGroup clients = new DefaultChannelGroup("mongodb-channels", workerGroup.next());
      serverChannel = new ServerBootstrap()//
          .group(acceptGroup, workerGroup)//
          .channel(NioServerSocketChannel.class)//
          .option(ChannelOption.SO_BACKLOG, BACKLOG)//
          .childOption(ChannelOption.TCP_NODELAY, Boolean.TRUE)//
          .childHandler(new ConnectionInitializer(clients))//
          .bind(new InetSocketAddress(host, port)).syncUninterruptibly().channel();
    } catch (final Throwable e) {
      shutdown();
      throw e;
    }
  }

  /** The local address the listener is bound to, or null when it is not listening. */
  InetSocketAddress getLocalAddress() {
    final Channel channel = serverChannel;
    return channel != null ? (InetSocketAddress) channel.localAddress() : null;
  }

  /** Stops listening, closes the connections and waits for the threads to end. */
  void shutdown() {
    final Channel channel = serverChannel;
    if (channel != null) {
      channel.close().syncUninterruptibly();
      serverChannel = null;
    }

    // Shutting the event loops down closes the connections they serve
    if (acceptGroup != null)
      acceptGroup.shutdownGracefully(0, SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    if (workerGroup != null)
      workerGroup.shutdownGracefully(0, SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    if (acceptGroup != null)
      acceptGroup.terminationFuture().syncUninterruptibly();
    if (workerGroup != null)
      workerGroup.terminationFuture().syncUninterruptibly();

    backend.close();
  }

  private final class ConnectionInitializer extends ChannelInitializer<SocketChannel> {
    private final ChannelGroup clients;

    private ConnectionInitializer(final ChannelGroup clients) {
      this.clients = clients;
    }

    @Override
    protected void initChannel(final SocketChannel channel) {
      channel.pipeline()//
          .addLast(new MongoWireReplyEncoder())//
          .addLast(new MongoWireMessageEncoder())//
          .addLast(new MongoWireProtocolHandler())//
          .addLast(new MongoConnectionAdmission(newConnections, idleConnections))//
          .addLast(new MongoDatabaseHandler(backend, clients))//
          .addLast(new MongoExceptionHandler());
    }
  }
}
