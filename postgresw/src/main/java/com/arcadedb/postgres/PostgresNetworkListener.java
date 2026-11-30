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
package com.arcadedb.postgres;

import com.arcadedb.exception.ArcadeDBException;
import com.arcadedb.log.LogManager;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ServerException;
import com.arcadedb.server.network.AcceptFailureHandler;
import com.arcadedb.server.network.MultiAddressServerSocket;
import com.arcadedb.server.network.PreAuthConnectionGate;
import com.arcadedb.server.network.ServerSocketFactory;

import java.io.IOException;
import java.net.*;
import java.util.logging.Level;

public class PostgresNetworkListener extends Thread {
  private final    ArcadeDBServer         server;
  private final    ServerSocketFactory    socketFactory;
  /** Bounds how many accepted connections can sit un-authenticated at once (issue #6412). */
  private final    PreAuthConnectionGate  preAuthGate;
  private final    AcceptFailureHandler   failureHandler = new AcceptFailureHandler("PSQL");
  private volatile MultiAddressServerSocket serverSocket;
  private volatile boolean                active          = true;
  private final    PostgresSslHelper      sslHelper;

  public PostgresNetworkListener(final ArcadeDBServer server,
                                 final ServerSocketFactory iSocketFactory,
                                 final PostgresSslHelper sslHelper,
                                 final String hostName,
                                 final String hostPortRange) {
    super(server.getServerName() + " PostgresW listening at " + hostName + ":" + hostPortRange);

    this.server = server;
    this.socketFactory = iSocketFactory;
    this.sslHelper = sslHelper;
    // Built here rather than at field initialisation so the cap comes from THIS server's configuration; the
    // setting is SCOPE.SERVER and the GlobalConfiguration enum only ever carries a -D or an environment
    // variable (issue #7233).
    this.preAuthGate = new PreAuthConnectionGate("PSQL", server.getConfiguration());

    listen(hostName, hostPortRange);
    start();
  }

  @Override
  public void run() {
    try {
      while (active) {
        try {
          final Socket socket;
          try {
            socket = serverSocket.accept();
          } catch (final Throwable e) {
            // The socket itself failed, which it keeps doing at once on every call for as long as the cause lasts: retried at
            // a bounded rate rather than in a hot loop
            if (active)
              failureHandler.handleAcceptFailure(this, "Error accepting client connections", e);
            continue;
          }

          // One thread and one file descriptor are committed here, before the client has proved anything: past
          // the cap the socket is closed straight away rather than being given either (issue #6412). The refusal
          // is a close and not an ErrorResponse because writing one would be an I/O the refused peer could stall,
          // on the accept thread, which is the one thing that must never be stallable.
          final PreAuthConnectionGate.Ticket ticket = preAuthGate.accept(socket);
          if (ticket == null) {
            preAuthGate.logRefusal(this, socket.getRemoteSocketAddress());
            try {
              socket.close();
            } catch (final IOException e) {
              // IGNORE IT: THE CONNECTION IS BEING DROPPED ANYWAY
            }
            continue;
          }

          socket.setPerformancePreferences(0, 2, 1);

          try {
            // CREATE A NEW PROTOCOL INSTANCE
            // TODO: OPEN A DATABASE
            final PostgresNetworkExecutor connection = new PostgresNetworkExecutor(server, socket, null, ticket, sslHelper);
            startConnection(connection);
          } catch (final Throwable e) {
            // The executor never started, so nothing will hand the permit back for it or close its socket.
            ticket.abandon();
            throw e;
          }

        } catch (final Throwable e) {
          // An error is no more a reason to stop accepting than an exception is: nothing starts this thread again
          if (active)
            failureHandler.handle(this, "Error on client connection", e);
        }
      }
    } finally {
      if (serverSocket != null)
        serverSocket.close();
    }
  }

  /**
   * Starts the thread that serves an accepted connection.
   */
  void startConnection(final PostgresNetworkExecutor connection) {
    connection.start();
  }

  public void close() {
    this.active = false;

    if (serverSocket != null)
      serverSocket.close();
  }

  /**
   * The local port the server socket is bound to, or -1 if it is not bound (never bound, or closed).
   */
  public int getPort() {
    final MultiAddressServerSocket socket = serverSocket;
    return socket != null ? socket.getLocalPort() : -1;
  }

  @Override
  public String toString() {
    final MultiAddressServerSocket socket = serverSocket;
    return socket != null ? String.valueOf(socket) : getName();
  }

  /** The wire protocol version the server speaks, as announced in the startup log (issue #13773). */
  static String protocolVersionLabel() {
    return PostgresNetworkExecutor.PG_PROTOCOL_MAJOR + "." + PostgresNetworkExecutor.PG_PROTOCOL_MINOR;
  }

  /**
   * Initialize a server socket for communicating with the client.
   *
   * @param hostPortRange
   * @param hostName
   */
  private void listen(final String hostName, final String hostPortRange) {

    for (final int tryPort : getPorts(hostPortRange)) {
      try {
        serverSocket = MultiAddressServerSocket.bind(socketFactory, hostName, tryPort);

        if (serverSocket.getLocalPort() > 0) {
          LogManager.instance().log(this, Level.INFO,
              "Listening for incoming connections on $ANSI{green " + serverSocket + "} (protocol v."
                  + protocolVersionLabel() + ", TLS: " + sslHelper.getTlsMode() + ")");

          return;
        }
      } catch (final BindException be) {
        LogManager.instance().log(this, Level.WARNING, "Port %s:%d busy, trying the next available...", hostName,
            tryPort);
      } catch (final SocketException se) {
        LogManager.instance().log(this, Level.SEVERE, "Unable to create socket", se);
        throw new ArcadeDBException(se);
      } catch (final IOException ioe) {
        LogManager.instance().log(this, Level.SEVERE, "Unable to read data from an open socket", ioe);
        throw new ArcadeDBException(ioe);
      }
    }

    LogManager.instance()
        .log(this, Level.SEVERE, "Unable to listen for connections using the configured ports '%s' on host '%s'",
            hostPortRange,
            hostName);

    throw new ServerException(
        "Unable to listen for connections using the configured ports '" + hostPortRange + "' on host '" + hostName +
            "'");
  }

  /**
   * Parses a single port, a range {@code <from>-<to>} or a comma-separated list. A malformed value is refused with a
   * message naming it: since {@code arcadedb.postgres.port} became a string setting to carry a range (issue #8142) it
   * is no longer validated when it is set, and a bare {@link NumberFormatException} out of the listener's constructor
   * would not say which setting was wrong.
   */
  private static int[] getPorts(final String iHostPortRange) {
    try {
      final int[] ports = parsePorts(iHostPortRange);
      if (ports.length == 0)
        throw new IllegalArgumentException("empty port range");
      return ports;
    } catch (final RuntimeException e) {
      throw new ServerException("Invalid Postgres port setting '" + iHostPortRange
          + "': expected a port, a range '<from>-<to>' or a comma-separated list of ports", e);
    }
  }

  private static int[] parsePorts(final String iHostPortRange) {
    final int[] ports;

    if (iHostPortRange.contains(",")) {
      // MULTIPLE ENUMERATED PORTS
      final String[] portValues = iHostPortRange.split(",");
      ports = new int[portValues.length];
      for (int i = 0; i < portValues.length; ++i)
        ports[i] = Integer.parseInt(portValues[i].trim());

    } else if (iHostPortRange.contains("-")) {
      // MULTIPLE RANGE PORTS
      final String[] limits = iHostPortRange.split("-");
      final int lowerLimit = Integer.parseInt(limits[0].trim());
      final int upperLimit = Integer.parseInt(limits[1].trim());
      if (limits.length != 2 || upperLimit < lowerLimit)
        throw new IllegalArgumentException("malformed port range");
      ports = new int[upperLimit - lowerLimit + 1];
      for (int i = 0; i < upperLimit - lowerLimit + 1; ++i)
        ports[i] = lowerLimit + i;

    } else
      // SINGLE PORT SPECIFIED
      ports = new int[]{Integer.parseInt(iHostPortRange.trim())};

    return ports;
  }
}
