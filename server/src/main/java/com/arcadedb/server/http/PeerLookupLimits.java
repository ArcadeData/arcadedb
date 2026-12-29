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
package com.arcadedb.server.http;

import java.util.HashMap;

/**
 * Counts the peer lookups in flight against a total, a per-issuer, a per-client and a per-client-and-issuer limit. An
 * entry exists only while something is in flight for it, so the map is bounded by the total whatever callers send.
 * Used only where a network call to a peer follows, so a plain monitor is enough.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class PeerLookupLimits {
  private record ClientAndIssuer(Object client, String issuer) {
  }

  private final int                      maxTotal;
  private final int                      maxPerIssuer;
  private final int                      maxPerClient;
  private final int                      maxPerClientAndIssuer;
  private final HashMap<Object, Integer> inFlight = new HashMap<>();
  private       int                      total;

  PeerLookupLimits(final int maxTotal, final int maxPerIssuer, final int maxPerClient, final int maxPerClientAndIssuer) {
    this.maxTotal = maxTotal;
    this.maxPerIssuer = maxPerIssuer;
    this.maxPerClient = maxPerClient;
    this.maxPerClientAndIssuer = maxPerClientAndIssuer;
  }

  /**
   * Takes a place for one lookup, to be given back with {@link #release(String, Object)}.
   *
   * @param client what identifies the caller, {@code null} when the lookup is not made for one
   *
   * @return {@code false} when one of the limits is reached, and then nothing was taken
   */
  synchronized boolean tryAcquire(final String issuer, final Object client) {
    if (total >= maxTotal || held(issuer) >= maxPerIssuer)
      return false;
    if (client != null) {
      final ClientAndIssuer pair = new ClientAndIssuer(client, issuer);
      if (held(client) >= maxPerClient || held(pair) >= maxPerClientAndIssuer)
        return false;
      inFlight.merge(client, 1, Integer::sum);
      inFlight.merge(pair, 1, Integer::sum);
    }
    inFlight.merge(issuer, 1, Integer::sum);
    total++;
    return true;
  }

  synchronized void release(final String issuer, final Object client) {
    if (client != null) {
      giveBack(client);
      giveBack(new ClientAndIssuer(client, issuer));
    }
    giveBack(issuer);
    total--;
  }

  private int held(final Object key) {
    final Integer count = inFlight.get(key);
    return count != null ? count : 0;
  }

  private void giveBack(final Object key) {
    inFlight.computeIfPresent(key, (k, count) -> count > 1 ? count - 1 : null);
  }
}
