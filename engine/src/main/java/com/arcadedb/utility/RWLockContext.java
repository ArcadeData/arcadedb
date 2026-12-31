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

import com.arcadedb.exception.ArcadeDBException;
import com.arcadedb.exception.DatabaseOperationException;

import java.util.concurrent.Callable;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Reader/writer lock context. A single {@link ReentrantReadWriteLock} makes every reader write the same shared state word
 * (plus a per-thread hold counter) on acquire and release, so concurrent readers - which never wait on each other - still
 * slow down as threads are added (#8838). This context stripes the lock instead: a reader locks only the stripe picked by its
 * thread id, so readers on different stripes touch different memory, while a writer takes every stripe, always in the same
 * order, and so excludes every reader. Readers vastly outnumber writers (close, drop, schema changes), so the writer pays
 * the cost of the stripes. Semantics per thread are those of {@link ReentrantReadWriteLock}: reads and writes are reentrant,
 * a writer may take the read lock (downgrade), a reader must not ask for the write lock - {@link #writeLock()} refuses it
 * with an exception instead of letting the thread wait for itself forever (#10012).
 */
public class RWLockContext {
  private static final int MAX_STRIPES = 64;

  private final ReentrantReadWriteLock[] stripes;
  private final int                      stripeMask;
  private       boolean                  enableLocking = true;

  /**
   * Single lock, the cheapest choice for components whose readers are not hot (HTTP sessions, remote clients).
   */
  public RWLockContext() {
    this(1);
  }

  /**
   * @param stripeCount number of lock stripes, rounded up to a power of two and capped at {@link #MAX_STRIPES}
   */
  protected RWLockContext(final int stripeCount) {
    int n = 1;
    while (n < stripeCount && n < MAX_STRIPES)
      n <<= 1;
    stripes = new ReentrantReadWriteLock[n];
    for (int i = 0; i < n; i++)
      stripes[i] = new ReentrantReadWriteLock(true);
    stripeMask = n - 1;
  }

  /**
   * Stripe count that fits the CPUs of this JVM, fixed when the lock is built.
   */
  protected static int defaultStripeCount() {
    return Math.max(4, Runtime.getRuntime().availableProcessors());
  }

  protected ReentrantReadWriteLock.ReadLock readLock() {
    if (!enableLocking)
      return null;

    final ReentrantReadWriteLock.ReadLock rl = stripes[(int) Thread.currentThread().threadId() & stripeMask].readLock();
    // noopengrep: lock-not-released-in-finally - returned to the caller, which releases it through readUnlock() in a finally
    rl.lock();
    return rl;
  }

  /**
   * Takes the shared lock only if no other thread holds the exclusive one at this moment, and never waits: for a caller that holds
   * something a writer may be waiting for. It goes ahead of a writer that is still waiting. Released by {@link #releaseReadLock()}.
   */
  protected boolean tryReadLock() {
    return !enableLocking || stripes[(int) Thread.currentThread().threadId() & stripeMask].readLock().tryLock();
  }

  /** Releases what {@link #tryReadLock()} took, on the same thread. */
  protected void releaseReadLock() {
    if (enableLocking)
      stripes[(int) Thread.currentThread().threadId() & stripeMask].readLock().unlock();
  }

  protected void readUnlock(final ReentrantReadWriteLock.ReadLock rl) {
    if (rl != null)
      rl.unlock();
  }

  protected ReentrantReadWriteLock.WriteLock[] writeLock() {
    if (!enableLocking)
      return null;

    // A READER ASKING FOR THE WRITE LOCK WAITS FOR ITSELF FOREVER: A ReentrantReadWriteLock NEVER UPGRADES. THE ONLY
    // READ LOCK THIS THREAD CAN HOLD IS ITS OWN STRIPE, SO THAT IS THE ONE TO ASK. A WRITER THAT TOOK THE READ LOCK
    // TOO (A DOWNGRADE) STILL OWNS THE WRITE LOCK AND RE-ENTERS IT NORMALLY. REFUSED RATHER THAN PARKED: A DDL ISSUED
    // FROM A RECORD READ LISTENER, OR FROM ANYTHING ELSE RUNNING UNDER THE READ LOCK, USED TO HANG THE THREAD (#10012)
    final ReentrantReadWriteLock own = stripes[(int) Thread.currentThread().threadId() & stripeMask];
    if (own.getReadHoldCount() > 0 && !own.isWriteLockedByCurrentThread())
      throw new DatabaseOperationException("Cannot acquire the exclusive lock while this thread holds the shared lock: "
          + "a read lock cannot be upgraded. The operation (e.g. a schema change) was issued from code running under the "
          + "shared lock, such as a record read listener: run it outside of it");

    final ReentrantReadWriteLock.WriteLock[] wl = new ReentrantReadWriteLock.WriteLock[stripes.length];
    // ALWAYS IN THE SAME ORDER, SO TWO WRITERS CANNOT DEADLOCK EACH OTHER
    int i = 0;
    try {
      for (; i < stripes.length; i++) {
        wl[i] = stripes[i].writeLock();
        // noopengrep: lock-not-released-in-finally - returned to the caller; a failure halfway releases the stripes already taken
        wl[i].lock();
      }
    } catch (final Throwable t) {
      // NEVER LEAK THE STRIPES ALREADY TAKEN: THEIR READERS WOULD BLOCK FOREVER
      for (int k = i - 1; k >= 0; k--)
        wl[k].unlock();
      throw t;
    }
    return wl;
  }

  protected void writeUnlock(final ReentrantReadWriteLock.WriteLock[] wl) {
    if (wl != null)
      for (int i = wl.length - 1; i >= 0; i--)
        wl[i].unlock();
  }

  /**
   * Executes a callback in an shared lock.
   */
  public <RET> RET executeInReadLock(final Callable<RET> callable) {
    final ReentrantReadWriteLock.ReadLock rl = readLock();
    try {

      return callable.call();

    } catch (final RuntimeException e) {
      throw e;

    } catch (final Throwable e) {
      throw new ArcadeDBException("Error in execution in lock", e);

    } finally {
      readUnlock(rl);
    }
  }

  /**
   * Executes a callback in an exclusive lock.
   */
  public <RET> RET executeInWriteLock(final Callable<RET> callable) {
    final ReentrantReadWriteLock.WriteLock[] wl = writeLock();
    try {

      return callable.call();

    } catch (final RuntimeException e) {
      throw e;

    } catch (final Throwable e) {
      throw new ArcadeDBException("Error in execution in lock", e);

    } finally {
      writeUnlock(wl);
    }
  }

  /** Whether the calling thread holds the exclusive lock. {@code true} too while locking is disabled: nothing excludes anybody then. */
  public boolean isWriteLockedByCurrentThread() {
    // A WRITER HOLDS EVERY STRIPE, SO ANY OF THEM ANSWERS
    return !enableLocking || stripes[0].isWriteLockedByCurrentThread();
  }

  protected void setLockingEnabled(final boolean enabled) {
    this.enableLocking = enabled;
  }

  protected boolean isLockingEnabled() {
    return enableLocking;
  }
}
