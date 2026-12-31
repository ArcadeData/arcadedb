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
package com.arcadedb.engine.timeseries;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A delete (and a truncate) and a retention pass opened the replication session for all the shards
 * first and took the rewrite mutex of each shard inside it, while a compaction, a merge and a downsample take the mutex first and
 * open the session inside it. Opening a session never waits, so the two orders cannot deadlock, but a delete that met a shard whose
 * mutex a compaction (its lock-free phases) or a downsample (its fold) held was parked in the middle of an OPEN session. On an HA
 * leader every commit of the database waits for a session in progress, so every append waited behind a session that did nothing,
 * up to {@code arcadedb.ha.quorumTimeout}.
 * <p>
 * The delete and the retention now own the mutex of every shard, in shard order, before the session is opened. What is asserted is
 * the order, seen from the session the database is asked for: a second thread parked on the mutex of a shard has opened no session.
 * The waits are hang detectors, not latency bounds.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class TimeSeriesRewriteOwnershipBeforeSessionTest extends TestHelper {

  private static final long STEP      = 1_000L;
  private static final int  PER_BATCH = 120;
  private static final int  BATCHES   = 6;

  /** Two shards: a batch goes to one of them, alternately, so each holds sealed blocks and the last one is left in the mutable pages. */
  private static final int SHARDS = 2;

  /** What holds the rewrite mutex of the second shard while the operation is started. */
  enum Blocker {
    /** A compaction of the shard, parked just before the swap: it holds the mutex and an open session of its own. */
    COMPACTION,
    /** A phase that holds the mutex and no session, as the fold of a downsample or the lock-free phases of a compaction do. */
    LOCK_FREE_PHASE
  }

  enum Operation {
    /** {@code DELETE FROM <type> WHERE ts BETWEEN ...}: every shard in one session. */
    DELETE,
    /** Retention, which the maintenance scheduler runs and so does an explicit call. */
    RETENTION
  }

  private static final long DELETE_FROM = 100_000L;
  private static final long DELETE_TO   = 300_000L;
  private static final long CUTOFF      = 250_000L;

  @AfterEach
  void cleanUp() {
    TimeSeriesShard.TEST_PRE_PHASE4C_HOOK = null;
  }

  // Regression: #13344
  @ParameterizedTest(name = "{1} while a {0} holds the rewrite of the second shard")
  @MethodSource("combinations")
  @Timeout(180)
  void anOperationWaitingForTheMutexOfAShardHasOpenedNoSession(final Blocker blocker, final Operation operation) throws Exception {
    final TimeSeriesEngine engine = engineWithSealedBlocks("ts_13344_" + blocker + "_" + operation);
    final LocalDatabase local = (LocalDatabase) ((DatabaseInternal) database).getEmbedded();
    final DatabaseInternal wrapped = local.getWrappedDatabaseInstance();
    final ExecutorService executor = Executors.newFixedThreadPool(2);
    final CountDownLatch blockerHolds = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    try {
      final SessionSpy spy = new SessionSpy(wrapped, () -> false, () -> false);
      local.setWrappedDatabaseInstance(spy.proxy());

      final TimeSeriesShard second = engine.getShard(1);
      final Future<Object> blocking;
      switch (blocker) {
      case COMPACTION -> {
        TimeSeriesShard.TEST_PRE_PHASE4C_HOOK = () -> {
          TimeSeriesShard.TEST_PRE_PHASE4C_HOOK = null;
          blockerHolds.countDown();
          awaitQuietly(release);
        };
        blocking = executor.submit(() -> inContext(() -> {
          second.compact();
          return null;
        }));
      }
      case LOCK_FREE_PHASE -> blocking = executor.submit(() -> {
        second.acquireRewriteOwnership();
        try {
          blockerHolds.countDown();
          awaitQuietly(release);
        } finally {
          second.releaseRewriteOwnership();
        }
        return null;
      });
      default -> throw new IllegalStateException();
      }
      assertThat(blockerHolds.await(60, TimeUnit.SECONDS)).as("the blocker holds the rewrite of the second shard").isTrue();

      final AtomicReference<Thread> operationThread = new AtomicReference<>();
      // read on the thread that took the ownership: from another thread the mutex always reads as not owned
      final AtomicBoolean ownedAfterwards = new AtomicBoolean(true);
      final Future<Long> running = executor.submit(() -> inContext(() -> {
        operationThread.set(Thread.currentThread());
        final long result = switch (operation) {
          case DELETE -> engine.deleteSamples(DELETE_FROM, DELETE_TO, null);
          case RETENTION -> {
            engine.applyRetention(CUTOFF);
            yield 0L;
          }
        };
        boolean owned = false;
        for (int s = 0; s < SHARDS; s++)
          owned |= engine.getShard(s).isRewriteOwnedByCurrentThread();
        ownedAfterwards.set(owned);
        return result;
      }));

      // queued on the mutex of the shard the blocker holds: that is the point the operation cannot go past
      assertThat(awaitQueuedOnTheMutex(second, running)).as("the operation is queued on the rewrite mutex of the second shard").isTrue();

      assertThat(spy.sessionOwners).as("sessions the database was asked for so far").doesNotContain(operationThread.get());
      if (blocker == Blocker.COMPACTION)
        assertThat(spy.sessionOwners).as("the session of the compaction is the one that is open").hasSize(1);
      else
        assertThat(spy.sessionOwners).as("no session is open: the blocker holds none").isEmpty();
      assertThat(running.isDone()).as("the operation waits for the second shard").isFalse();

      release.countDown();
      final long answer = running.get(120, TimeUnit.SECONDS);
      blocking.get(120, TimeUnit.SECONDS);

      // all the shards of the statement shipped as one replication unit, as before
      assertThat(spy.sessionOwners.stream().filter(t -> t == operationThread.get()).count()).as("sessions opened by the operation")
          .isEqualTo(1L);

      final List<Long> expected = new ArrayList<>();
      for (int i = 0; i < BATCHES * PER_BATCH; i++) {
        final long ts = i * STEP;
        final boolean gone = operation == Operation.DELETE ? ts >= DELETE_FROM && ts <= DELETE_TO : ts < CUTOFF;
        if (!gone)
          expected.add(ts);
      }
      if (operation == Operation.DELETE)
        assertThat(answer).as("samples deleted").isEqualTo((long) (BATCHES * PER_BATCH - expected.size()));
      assertThat(timestamps(engine)).as("what the shards hold afterwards").isEqualTo(expected);
      assertThat(ownedAfterwards.get()).as("a rewrite still owned by the thread that ran the operation").isFalse();
    } finally {
      release.countDown();
      executor.shutdownNow();
      executor.awaitTermination(60, TimeUnit.SECONDS);
      local.setWrappedDatabaseInstance(wrapped);
      engine.close();
    }
  }

  static Stream<Arguments> combinations() {
    final List<Arguments> all = new ArrayList<>();
    for (final Blocker blocker : Blocker.values())
      for (final Operation operation : Operation.values())
        all.add(Arguments.of(blocker, operation));
    return all.stream();
  }

  // Regression: #13344
  /**
   * A session that is not granted (another maintenance pass holds it) is asked again after a pause, and the pause is not spent holding
   * the rewrite mutex of every shard: a compaction would wait for the whole retry. The ownership is taken again for each attempt, and
   * before the session of each.
   */
  @Test
  @Timeout(180)
  void aSessionThatIsNotGrantedIsRetriedWithoutHoldingTheRewriteOfAnyShardMeanwhile() throws Exception {
    final TimeSeriesEngine engine = engineWithSealedBlocks("ts_13344_retry");
    final LocalDatabase local = (LocalDatabase) ((DatabaseInternal) database).getEmbedded();
    final DatabaseInternal wrapped = local.getWrappedDatabaseInstance();
    try {
      final BooleanSupplier ownsEveryShard = () -> {
        for (int s = 0; s < SHARDS; s++)
          if (!engine.getShard(s).isRewriteOwnedByCurrentThread())
            return false;
        return true;
      };
      final BooleanSupplier ownsAnyShard = () -> {
        for (int s = 0; s < SHARDS; s++)
          if (engine.getShard(s).isRewriteOwnedByCurrentThread())
            return true;
        return false;
      };
      final SessionSpy spy = new SessionSpy(wrapped, ownsEveryShard, ownsAnyShard);
      spy.sessionsToDefer.set(2);
      local.setWrappedDatabaseInstance(spy.proxy());

      final long deleted = engine.deleteSamples(DELETE_FROM, DELETE_TO, null);

      assertThat(deleted).isEqualTo((DELETE_TO - DELETE_FROM) / STEP + 1);
      assertThat(spy.ownedAtSessionOpen).as("the rewrite of every shard was owned when each session was asked for")
          .containsExactly(true, true, true);
      // asked at the start of the statement and once before each pause
      assertThat(spy.ownedAtLeaderCheckOutsideSession).as("a pause between two attempts holds the rewrite of no shard").hasSizeGreaterThan(1)
          .containsOnly(false);
      for (int s = 0; s < SHARDS; s++)
        assertThat(engine.getShard(s).isRewriteOwnedByCurrentThread()).isFalse();
    } finally {
      local.setWrappedDatabaseInstance(wrapped);
      engine.close();
    }
  }

  // Regression: #13344
  /** A failure while the ownership is taken (a thread holding the compaction read lock of a shard) leaves no shard owned. */
  @Test
  @Timeout(60)
  void aRefusedRewriteLeavesNoShardOwned() throws Exception {
    final TimeSeriesEngine engine = engineWithSealedBlocks("ts_13344_refused");
    try {
      final TimeSeriesShard last = engine.getShard(SHARDS - 1);
      last.getCompactionLock().readLock().lock();
      try {
        assertThatThrownBy(() -> engine.deleteSamples(DELETE_FROM, DELETE_TO, null))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("compaction read lock");
        assertThatThrownBy(() -> engine.applyRetention(CUTOFF)).isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("compaction read lock");
      } finally {
        last.getCompactionLock().readLock().unlock();
      }
      for (int s = 0; s < SHARDS; s++)
        assertThat(engine.getShard(s).isRewriteOwnedByCurrentThread()).as("shard %d", s).isFalse();
      assertThat(timestamps(engine)).as("nothing was deleted by the refused calls").hasSize(BATCHES * PER_BATCH);

      // and the same calls go through once the lock is given back
      assertThat(engine.deleteSamples(DELETE_FROM, DELETE_TO, null)).isEqualTo((DELETE_TO - DELETE_FROM) / STEP + 1);
    } finally {
      engine.close();
    }
  }

  // Regression: #13344
  /**
   * The refusal for a compaction read lock this thread holds is decided for every shard BEFORE the first mutex is waited for: a
   * statement that held the read lock of a later shard and waited for the mutex of an earlier one, which another statement owns
   * while it waits for that read lock to be given back, would wait for it for ever. The timeout is a hang detector for that.
   */
  @Test
  @Timeout(60)
  void aReadLockHeldOnALaterShardIsRefusedWithoutWaitingForTheMutexOfAnEarlierOne() throws Exception {
    final TimeSeriesEngine engine = engineWithSealedBlocks("ts_13344_refused_first");
    final ExecutorService executor = Executors.newSingleThreadExecutor();
    final CountDownLatch holds = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    try {
      final TimeSeriesShard first = engine.getShard(0);
      executor.submit(() -> {
        first.acquireRewriteOwnership();
        try {
          holds.countDown();
          awaitQuietly(release);
        } finally {
          first.releaseRewriteOwnership();
        }
      });
      assertThat(holds.await(30, TimeUnit.SECONDS)).as("another thread owns the rewrite of the first shard").isTrue();

      final TimeSeriesShard last = engine.getShard(SHARDS - 1);
      last.getCompactionLock().readLock().lock();
      try {
        assertThatThrownBy(() -> engine.deleteSamples(DELETE_FROM, DELETE_TO, null)).isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("compaction read lock");
        assertThatThrownBy(() -> engine.applyRetention(CUTOFF)).isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("compaction read lock");
      } finally {
        last.getCompactionLock().readLock().unlock();
      }
    } finally {
      release.countDown();
      executor.shutdownNow();
      executor.awaitTermination(30, TimeUnit.SECONDS);
      engine.close();
    }
  }

  // ---- Helpers ----

  /**
   * Answers what the database is asked for, and records who asked for a replication session: the sessions are counted and the thread
   * that opened each is kept. The first {@link #sessionsToDefer} sessions are not granted, as a session another pass holds is not.
   */
  private static final class SessionSpy implements InvocationHandler {
    final DatabaseInternal     wrapped;
    final BooleanSupplier      ownsEveryShard;
    final BooleanSupplier      ownsAnyShard;
    final List<Thread>         sessionOwners                    = new CopyOnWriteArrayList<>();
    final List<Boolean>        ownedAtSessionOpen               = new CopyOnWriteArrayList<>();
    final List<Boolean>        ownedAtLeaderCheckOutsideSession = new CopyOnWriteArrayList<>();
    final AtomicInteger        sessionsToDefer                  = new AtomicInteger();
    final ThreadLocal<Boolean> inSession                        = new ThreadLocal<>();

    SessionSpy(final DatabaseInternal wrapped, final BooleanSupplier ownsEveryShard, final BooleanSupplier ownsAnyShard) {
      this.wrapped = wrapped;
      this.ownsEveryShard = ownsEveryShard;
      this.ownsAnyShard = ownsAnyShard;
    }

    DatabaseInternal proxy() {
      return (DatabaseInternal) Proxy.newProxyInstance(DatabaseInternal.class.getClassLoader(), new Class<?>[] { DatabaseInternal.class },
          this);
    }

    @Override
    public Object invoke(final Object proxy, final Method method, final Object[] args) throws Throwable {
      final String name = method.getName();
      if ("runWithCompactionReplication".equals(name)) {
        sessionOwners.add(Thread.currentThread());
        ownedAtSessionOpen.add(ownsEveryShard.getAsBoolean());
        if (sessionsToDefer.getAndUpdate(n -> n > 0 ? n - 1 : 0) > 0)
          return false;
        inSession.set(Boolean.TRUE);
        try {
          return forward(method, args);
        } finally {
          inSession.remove();
        }
      }
      if ("isLeader".equals(name) && inSession.get() == null)
        ownedAtLeaderCheckOutsideSession.add(ownsAnyShard.getAsBoolean());
      return forward(method, args);
    }

    private Object forward(final Method method, final Object[] args) throws Throwable {
      try {
        return method.invoke(wrapped, args);
      } catch (final InvocationTargetException e) {
        throw e.getCause();
      }
    }
  }

  /** Waits until the thread running {@code running} is queued on the rewrite mutex of {@code shard}; false if it ended or time ran out. */
  private static boolean awaitQueuedOnTheMutex(final TimeSeriesShard shard, final Future<?> running) throws InterruptedException {
    final long deadline = System.nanoTime() + 30_000_000_000L;
    while (!running.isDone() && System.nanoTime() < deadline) {
      if (shard.hasRewriteWaiting())
        return true;
      Thread.sleep(5);
    }
    return false;
  }

  private static void awaitQuietly(final CountDownLatch latch) {
    try {
      latch.await(120, TimeUnit.SECONDS);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /**
   * An engine of {@link #SHARDS} shards fed {@link #BATCHES} batches of {@link #PER_BATCH} samples one second apart, each batch to the
   * next shard in turn. Every batch but the last is sealed, so both shards hold sealed blocks and the second holds a batch of mutable
   * samples a compaction can seal.
   */
  private TimeSeriesEngine engineWithSealedBlocks(final String name) throws Exception {
    database.begin();
    final TimeSeriesEngine engine = new TimeSeriesEngine((DatabaseInternal) database, name, List.of(
        new ColumnDefinition("ts", Type.LONG, ColumnDefinition.ColumnRole.TIMESTAMP),
        new ColumnDefinition("host", Type.STRING, ColumnDefinition.ColumnRole.TAG),
        new ColumnDefinition("v", Type.DOUBLE, ColumnDefinition.ColumnRole.FIELD)), SHARDS);
    database.commit();
    for (int b = 0; b < BATCHES; b++) {
      final long[] timestamps = new long[PER_BATCH];
      final Object[] hosts = new Object[PER_BATCH];
      final Object[] values = new Object[PER_BATCH];
      for (int i = 0; i < PER_BATCH; i++) {
        timestamps[i] = ((long) b * PER_BATCH + i) * STEP;
        hosts[i] = "a";
        values[i] = (double) i;
      }
      database.begin();
      engine.appendSamples(timestamps, hosts, values);
      database.commit();
      if (b < BATCHES - 1) {
        database.begin();
        engine.compactAll();
        database.commit();
      }
    }
    assertThat(engine.getShard(0).getSealedStore().getBlockCount()).as("sealed blocks of the first shard").isEqualTo(BATCHES / 2);
    assertThat(engine.getShard(1).getSealedStore().getBlockCount()).as("sealed blocks of the second shard").isEqualTo(BATCHES / 2 - 1);
    return engine;
  }

  private List<Long> timestamps(final TimeSeriesEngine engine) throws Exception {
    database.begin();
    try {
      final List<Long> timestamps = new ArrayList<>();
      for (final Object[] row : engine.query(Long.MIN_VALUE, Long.MAX_VALUE, null, null))
        timestamps.add((Long) row[0]);
      return timestamps;
    } finally {
      database.commit();
    }
  }

  private <T> T inContext(final Callable<T> work) throws Exception {
    DatabaseContext.INSTANCE.init((DatabaseInternal) database);
    try {
      return work.call();
    } finally {
      DatabaseContext.INSTANCE.removeContext(database.getDatabasePath());
    }
  }
}
