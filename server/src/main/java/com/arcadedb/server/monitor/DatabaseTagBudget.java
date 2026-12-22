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
package com.arcadedb.server.monitor;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The database names a RED timer may carry in its {@code db} tag: the first {@code maxNames} distinct names, kept for the life of the
 * JVM, after which {@link #admit} refuses a new one and the caller records it under the constant {@code other} instead.
 * <p>
 * The registry-side {@code MeterFilter.maximumAllowableTags} the server installs on the same tag counts distinct values for the life
 * of the JVM too, and DENIES a meter whose value would be one too many: a sample recorded under such a meter is dropped, not
 * collapsed. The timer caches only reached the collapse onto {@code other} at ten times as many cached tuples as the filter allows
 * names, so past the budget every sample of a new database vanished - none of the series of {@code arcadedb.query.duration} and
 * {@code arcadedb.http.requests} carried it, the {@code other} one included. Counting the names here, with the same limit the filter
 * is given, makes the collapse engage first, so the filter stays what it is meant to be: a backstop nothing reaches.
 * <p>
 * Names are never released: the filter does not release its own, so a slot freed here could be handed to a name the filter would
 * then deny.
 */
public final class DatabaseTagBudget {
  private final int         maxNames;
  private final Set<String> admitted = ConcurrentHashMap.newKeySet();

  public DatabaseTagBudget(final int maxNames) {
    this.maxNames = maxNames;
  }

  /**
   * True when {@code database} may be a tag value: it was admitted before, or there is room for one more name. A name that does not
   * fit is refused every time it is asked, so its samples all land on the same overflow series.
   */
  public boolean admit(final String database) {
    // The common case, once per distinct name and never again: the caller's cache answers the repeats
    if (admitted.contains(database))
      return true;

    // Full for good (nothing is released), so a name that did not fit costs no lock on its later queries either. Looked up again:
    // another thread may have admitted this very name, as the last one, since the lookup above
    if (admitted.size() >= maxNames)
      return admitted.contains(database);

    // Rare (a new name), and the check and the add are one step so concurrent first uses cannot admit more than the budget
    synchronized (admitted) {
      if (admitted.contains(database))
        return true;
      if (admitted.size() >= maxNames)
        return false;
      admitted.add(database);
      return true;
    }
  }

  /** Number of names admitted so far. */
  public int size() {
    return admitted.size();
  }

  /** Forgets every admitted name. For tests only: a running server never releases one. */
  public void reset() {
    synchronized (admitted) {
      admitted.clear();
    }
  }
}
