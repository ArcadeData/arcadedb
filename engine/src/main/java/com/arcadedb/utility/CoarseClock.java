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
package com.arcadedb.utility;

/**
 * The wall clock at a {@link #RESOLUTION_MS} resolution, for the hot paths that only need to know roughly when
 * something happened: reading it is a volatile read, where {@link System#currentTimeMillis()} is a clock call on every
 * invocation - measurably slower, and on some platforms (macOS) one that stops scaling when many threads make it at
 * once (issue #8523: the database's "last used" stamp, taken on every schema lookup and record read, made a parallel
 * scan on 12 threads no faster than on one). One daemon thread per JVM keeps it current, started on first use.
 * <p>
 * Never use it to measure a duration or to enforce a deadline: it can lag the real clock by one resolution step. The one place a
 * window is read from it on purpose is the page cache's eviction throttle (#12971), where 10 ms of lag is irrelevant against a
 * 100 ms window. On the JVM nothing owns the ticker thread, so an interrupt of it is consumed and it keeps ticking: a clock that
 * stopped would freeze every reader of it for the rest of the JVM. In a native image the interrupt is the isolate tear-down,
 * which interrupts every Java thread, daemons included, and waits for each to exit: there the ticker exits on it, or the
 * tear-down (and the host process embedding the isolate) would hang forever.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class CoarseClock {
  public static final long RESOLUTION_MS = 10;

  /** The property {@code org.graalvm.nativeimage.ImageInfo} reads: "runtime" only in a running native image. */
  private static final boolean NATIVE_IMAGE = "runtime".equals(System.getProperty("org.graalvm.nativeimage.imagecode"));

  private static volatile long now = System.currentTimeMillis();

  static {
    final Thread ticker = new Thread(ticker(NATIVE_IMAGE), "ArcadeDB-CoarseClock");
    ticker.setDaemon(true);
    ticker.start();
  }

  /** The loop of the ticker thread. Package-private so a test can run both behaviors on the JVM. */
  static Runnable ticker(final boolean exitOnInterrupt) {
    return () -> {
      while (true) {
        try {
          Thread.sleep(RESOLUTION_MS);
        } catch (final InterruptedException e) { // noopengrep: interrupted-exception-swallowed - see below
          if (exitOnInterrupt) {
            // native image: the isolate tear-down is waiting for this thread to exit
            Thread.currentThread().interrupt();
            return;
          }
          // NOT FATAL on the JVM: nothing owns this thread, and a clock that stops ticking freezes every reader of it for the rest
          // of the JVM (the page cache's eviction throttle would never open again, #12971). The interrupt is consumed, the loop goes on
        }
        now = System.currentTimeMillis();
      }
    };
  }

  private CoarseClock() {
  }

  /** The wall clock in milliseconds, at most {@link #RESOLUTION_MS} behind {@link System#currentTimeMillis()}. */
  public static long currentTimeMillis() {
    return now;
  }
}
