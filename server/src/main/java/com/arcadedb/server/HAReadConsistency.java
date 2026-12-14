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
package com.arcadedb.server;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;

import java.util.Locale;

/**
 * The read consistency of a client request on a server configured for high availability, decided in one place for every transport
 * that lets a request name it (HTTP and gRPC): which level applies, and whether that level can only be honoured by a database that
 * is part of the Raft cluster.
 * <p>
 * The second question matters while a restarted node is starting. Its listeners answer before the HA plugin has wrapped the
 * databases ({@link ArcadeDBServer#isAwaitingHAWrapper()}), and in that window a database is the plain instance: what the crash
 * recovery left on disk, before the Raft log was replayed over it. A read that needs the log to be answered correctly must be
 * refused there, by every transport alike, instead of being served from a copy that misses acknowledged writes (issues #14419,
 * #14725).
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class HAReadConsistency {
  /** What a transport tells the client of a read refused because the database it reached is not part of the Raft cluster yet. */
  public static final String STARTING_REFUSAL            =
      "This server is starting: its database is not part of the Raft cluster yet, so a read that asks for "
          + "LINEARIZABLE or READ_YOUR_WRITES consistency cannot be answered. Retry in a moment";
  /** The window lasts until the HA plugin has started Raft: the client is asked to wait, not to retry at once. */
  public static final long   STARTING_RETRY_AFTER_SECONDS = 1L;

  private HAReadConsistency() {
  }

  /**
   * The level {@code name} spells, in any case, or null when it names none (or is null): no read-consistency context is set for
   * such a read, so it is served as EVENTUAL.
   */
  public static Database.READ_CONSISTENCY levelOf(final String name) {
    if (name == null)
      return null;
    try {
      return Database.READ_CONSISTENCY.valueOf(name.toUpperCase(Locale.ROOT));
    } catch (final IllegalArgumentException e) {
      return null;
    }
  }

  /**
   * The level a request that names none is read at: {@code arcadedb.ha.readConsistency} of the server.
   * <p>
   * It is a SCOPE.SERVER setting: {@code ALTER DATABASE} refuses it, and the configuration file and {@code SET SERVER SETTING}
   * write the configuration of the server, which the configuration of a database never inherits. So it is read from
   * {@code serverConfiguration}, which falls back to the process-wide value a system property or an environment variable sets, and
   * never from {@code database.getConfiguration()}, which holds nothing an operator can put there.
   */
  public static Database.READ_CONSISTENCY serverDefault(final ContextConfiguration serverConfiguration) {
    return levelOf(serverConfiguration.getValueAsString(GlobalConfiguration.HA_READ_CONSISTENCY));
  }

  /**
   * The level a request is read at: the one it names, else the default of the server. The default is looked up only for a request
   * that names none, so a request that names its level pays no lookup.
   */
  public static Database.READ_CONSISTENCY effectiveLevel(final Database.READ_CONSISTENCY requested,
      final ContextConfiguration serverConfiguration) {
    return requested != null ? requested : serverDefault(serverConfiguration);
  }

  /**
   * Whether a read at {@code level} needs the Raft log to be answered correctly, which a database that is not wrapped by the HA
   * plugin cannot do: LINEARIZABLE, or READ_YOUR_WRITES with a bookmark to wait for. READ_YOUR_WRITES without a bookmark names no
   * write to read, and EVENTUAL promises nothing about recency, even with a bookmark: the wrapped database waits for neither, so
   * they are served.
   *
   * @param level       the effective level of the request (see {@link #effectiveLevel}), null for none
   * @param hasBookmark whether the request names a commit index to read after
   */
  public static boolean needsTheRaftLog(final Database.READ_CONSISTENCY level, final boolean hasBookmark) {
    return level == Database.READ_CONSISTENCY.LINEARIZABLE || (level == Database.READ_CONSISTENCY.READ_YOUR_WRITES && hasBookmark);
  }
}
