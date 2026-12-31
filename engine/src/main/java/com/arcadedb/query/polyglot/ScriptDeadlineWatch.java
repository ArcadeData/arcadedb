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
package com.arcadedb.query.polyglot;

import com.arcadedb.log.LogManager;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;

/**
 * Tells the scripts of the whole JVM that the deadline of the statement they run for has passed: a guest program reaches no
 * {@code WorkGuard}, so nobody on its own thread can notice.
 * <p>
 * A look at every watched script each {@link #PERIOD_MS} rather than a timer per script: a function may be called once per row, and
 * joining and leaving a concurrent set costs far less than arming a timer, which wakes the thread of the timer every time. The price is a
 * deadline noticed up to one period late.
 * <p>
 * One daemon thread for the JVM, which exists only while there is a script to watch and only decides: {@link Watched#expire()} hands the
 * interruption, which waits for the script to unwind, to a thread of its own.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class ScriptDeadlineWatch {
  static final long PERIOD_MS = 50;

  private static final Set<Watched>  WATCHED = ConcurrentHashMap.newKeySet();
  /** Whether a look is scheduled. */
  private static final AtomicBoolean LOOKING = new AtomicBoolean();

  /** A script that has to be told. */
  interface Watched {
    /** Epoch millis. */
    long getDeadline();

    /** Called once the deadline has passed, after the script was withdrawn from the watch. It must not block. */
    void expire();
  }

  private ScriptDeadlineWatch() {
  }

  static void add(final Watched script) {
    WATCHED.add(script);
    scheduleLook();
  }

  static void remove(final Watched script) {
    WATCHED.remove(script);
  }

  /**
   * Schedules the next look unless one is scheduled already or nothing is watched. {@link #add} writes the set and then reads the flag,
   * {@link #look} clears the flag and then reads the set: whichever comes second sees what the other wrote, so no script is left in the
   * set without a look to come.
   */
  private static void scheduleLook() {
    if (!WATCHED.isEmpty() && !LOOKING.get() && LOOKING.compareAndSet(false, true))
      Timer.INSTANCE.schedule(ScriptDeadlineWatch::look, PERIOD_MS, TimeUnit.MILLISECONDS);
  }

  private static void look() {
    try {
      final long now = System.currentTimeMillis();
      for (final Watched script : WATCHED)
        // Past the deadline, not at it: the same comparison the check that reports the timeout makes
        if (now > script.getDeadline() && WATCHED.remove(script))
          script.expire();
    } catch (final Throwable t) {
      LogManager.instance().log(ScriptDeadlineWatch.class, Level.WARNING, "Error interrupting a script past its deadline", t);
    } finally {
      LOOKING.set(false);
      scheduleLook();
    }
  }

  private static final class Timer {
    static final ScheduledThreadPoolExecutor INSTANCE = create();

    private static ScheduledThreadPoolExecutor create() {
      final ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(1, runnable -> {
        final Thread thread = new Thread(runnable, "ArcadeDB-ScriptDeadline");
        thread.setDaemon(true);
        return thread;
      });
      timer.setKeepAliveTime(60L, TimeUnit.SECONDS);
      timer.allowCoreThreadTimeOut(true);
      return timer;
    }
  }
}
