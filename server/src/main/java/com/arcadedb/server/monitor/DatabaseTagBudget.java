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

import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.config.MeterFilter;
import io.micrometer.core.instrument.config.MeterFilterReply;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The database names a RED timer may carry in its {@code db} tag: at most {@code maxNames} distinct names at a time. Past that
 * {@link #admit} refuses a new one and the caller records it under the constant {@code other} instead.
 * <p>
 * The server used to pair the timer caches with a {@code MeterFilter.maximumAllowableTags} on the same tag, which DENIES a meter
 * whose value would be one too many: a sample recorded under such a meter is dropped, not collapsed. The caches only reached the
 * collapse onto {@code other} at ten times as many cached tuples as the filter allowed names, so past the budget every sample of
 * a new database vanished - none of the series of {@code arcadedb.query.duration} and {@code arcadedb.http.requests} carried it,
 * the {@code other} one included (issue #15077). Counting the names here makes the collapse engage first.
 * <p>
 * That filter also counted the names for the life of the JVM and never forgot one, so a server that creates and drops databases
 * ran out of names after a thousand drops, however few databases it had left, and from then on every new database was only ever
 * {@code other}. The registry-side backstop is therefore {@link #meterFilter(String)}, which asks this same budget: a name is
 * {@link #release released} when its database is dropped and its series are removed, and the slot goes to the next database.
 * One count for the cache and for the registry, so the two cannot disagree again.
 */
public final class DatabaseTagBudget {
  private final int         maxNames;
  private final Set<String> admitted = ConcurrentHashMap.newKeySet();

  public DatabaseTagBudget(final int maxNames) {
    this.maxNames = maxNames;
  }

  /**
   * True when {@code database} may be a tag value: it is admitted already, or there is room for one more name. A name that does
   * not fit is refused for as long as the budget is full, so its samples all land on the same overflow series.
   */
  public boolean admit(final String database) {
    // The common case, once per distinct name and never again: the caller's cache answers the repeats
    if (admitted.contains(database))
      return true;

    // Full, so a name that did not fit costs no lock on its later queries either. Looked up again: another thread may have
    // admitted this very name, as the last one, since the lookup above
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

  /**
   * Gives back the slot of {@code database}: it was dropped and its series were removed, so the name is no value of the tag any
   * more. Called after the removal. A sample of the database that missed its cache before the drop and registers after this is
   * admitted again while there is room, like any name: one series, which the next drop of the name removes.
   */
  public void release(final String database) {
    admitted.remove(database);
  }

  /**
   * The registry-side backstop of this budget: denies a meter named {@code meterName} whose {@code db} tag is a name this budget
   * does not admit, so a path around the cache that owns the budget cannot register more names than the cache itself would. The
   * values of the tag that name no database ({@link DroppedDatabaseMetrics#isReservedDbTag}) always pass: they are the series the
   * refused names are collapsed onto. Asked when a meter is created, never when it records.
   */
  public MeterFilter meterFilter(final String meterName) {
    return new MeterFilter() {
      @Override
      public MeterFilterReply accept(final Meter.Id id) {
        if (!meterName.equals(id.getName()))
          return MeterFilterReply.NEUTRAL;
        final String database = id.getTag("db");
        // NEUTRAL and not ACCEPT: the filters on the other tags of the meter still have their say
        return DroppedDatabaseMetrics.isReservedDbTag(database) || admit(database) ? MeterFilterReply.NEUTRAL : MeterFilterReply.DENY;
      }
    };
  }

  /** Number of names admitted now. */
  public int size() {
    return admitted.size();
  }

  /** Forgets every admitted name: the meters that carried them are all gone (the server dismantled its metrics), or a test starts over. */
  public void reset() {
    synchronized (admitted) {
      admitted.clear();
    }
  }
}
