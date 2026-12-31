/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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
package com.arcadedb.server.ha.raft;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.log.LogManager;
import com.sun.management.ThreadMXBean;
import org.apache.ratis.metrics.MetricRegistries;
import org.apache.ratis.metrics.MetricRegistryInfo;
import org.apache.ratis.metrics.RatisMetricRegistry;
import org.apache.ratis.metrics.impl.RatisMetricRegistryImpl;
import org.apache.ratis.thirdparty.com.codahale.metrics.Snapshot;
import org.apache.ratis.thirdparty.com.codahale.metrics.Timer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Where the time and the garbage of a replicated commit go: concurrent writers on the leader of a 3-node cluster, each in a
 * bucket of its own so that no two transactions touch the same page. Reports throughput, commit latency, the bytes the JVM
 * allocated per transaction, and the Ratis timers of the leader and the followers (log flush and sync, append round trip).
 * <p>
 * The three nodes share one JVM, one disk and the loopback interface: the allocation figure covers the leader and both
 * followers, and the network share of the latency is close to nothing. Compare two builds on one machine with it; do not read
 * its latencies as those of a cluster.
 * <p>
 * Run with {@code mvn -pl ha-raft -am test -Dtest=RaftCommitPathBenchmark -DexcludedGroups= -Dsurefire.failIfNoSpecifiedTests=false}.
 * The report is appended to {@code target/raft-commit-path-benchmark.txt}.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
@Tag("benchmark")
class RaftCommitPathBenchmark extends BaseRaftHATest {

  @Override
  protected int getServerCount() {
    return 3;
  }

  /** {@code -Dbenchmark.raftLogMetadata=false} measures the commit without the log entry that records it. */
  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    config.setValue(GlobalConfiguration.HA_RAFT_LOG_METADATA,
        Boolean.parseBoolean(System.getProperty("benchmark.raftLogMetadata", "true")));
  }

  @ParameterizedTest(name = "{0} threads, {1} bytes")
  @CsvSource({ "1,100,100,500", "8,100,100,300", "32,100,50,200", "1,1000000,30,150", "8,1000000,10,50" })
  void commit(final int threads, final int payloadBytes, final int warmupPerThread, final int txPerThread) throws Exception {
    final int leaderIndex = findLeaderIndex();
    assertThat(leaderIndex).as("a leader must be elected").isGreaterThanOrEqualTo(0);
    final Database db = getServer(leaderIndex).getDatabaseForOperator(getDatabaseName());

    for (int t = 0; t < threads; t++)
      db.command("sql", "CREATE DOCUMENT TYPE Bench" + t + " BUCKETS 1");

    run(db, threads, payloadBytes, warmupPerThread);

    final ThreadMXBean memory = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    final long allocatedBefore = memory.getTotalThreadAllocatedBytes();
    final long begin = System.nanoTime();
    final long[] latencies = run(db, threads, payloadBytes, txPerThread);
    final long elapsed = System.nanoTime() - begin;
    waitForReplicationIsCompleted(leaderIndex);
    final long allocated = memory.getTotalThreadAllocatedBytes() - allocatedBefore;

    for (int t = 0; t < threads; t++)
      assertThat(db.countType("Bench" + t, false)).isEqualTo(warmupPerThread + txPerThread);

    Arrays.sort(latencies);
    final int n = latencies.length;
    final StringBuilder report = new StringBuilder(2048);
    report.append(String.format("%n==== %d threads, %,d byte payload, %,d transactions ====%n", threads, payloadBytes, n));
    report.append(String.format("throughput %,.0f tx/s | commit avg %.2f ms, median %.2f ms, p95 %.2f ms, p99 %.2f ms%n",
        n / (elapsed / 1e9), Arrays.stream(latencies).average().orElse(0) / 1e6, latencies[n / 2] / 1e6,
        latencies[(int) (n * 0.95)] / 1e6, latencies[(int) (n * 0.99)] / 1e6));
    report.append(String.format("allocated per tx (3 nodes) %,d bytes%n", allocated / n));
    appendRatisTimers(report, peerIdForIndex(leaderIndex));

    LogManager.instance().log(this, Level.WARNING, "%s", report);
    Files.writeString(Path.of("target", "raft-commit-path-benchmark.txt"), report, StandardOpenOption.CREATE,
        StandardOpenOption.APPEND);
  }

  private static long[] run(final Database db, final int threads, final int payloadBytes, final int txPerThread) throws Exception {
    final long[] latencies = new long[threads * txPerThread];
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final CountDownLatch start = new CountDownLatch(1);
    final Thread[] writers = new Thread[threads];
    for (int t = 0; t < threads; t++) {
      final int id = t;
      writers[t] = new Thread(() -> {
        // Random bytes, so that LZ4 leaves the entry at the size asked for
        final byte[] payload = new byte[payloadBytes];
        new Random(id).nextBytes(payload);
        try {
          start.await();
          for (int i = 0; i < txPerThread; i++) {
            final long t0 = System.nanoTime();
            db.transaction(() -> db.newDocument("Bench" + id).set("payload", payload).save());
            latencies[id * txPerThread + i] = System.nanoTime() - t0;
          }
        } catch (final Throwable e) {
          failure.compareAndSet(null, e);
        }
      }, "commit-path-writer-" + t);
      writers[t].start();
    }
    start.countDown();
    for (final Thread writer : writers)
      writer.join();
    assertThat(failure.get()).isNull();
    return latencies;
  }

  /** Every Ratis timer that recorded something, by member. A member id starts with the id of its peer. */
  private static void appendRatisTimers(final StringBuilder report, final String leaderId) {
    for (final RatisMetricRegistry registry : MetricRegistries.global().getMetricRegistries()) {
      if (!(registry instanceof RatisMetricRegistryImpl impl))
        continue;
      final MetricRegistryInfo info = registry.getMetricRegistryInfo();
      final String role = info.getPrefix().startsWith(leaderId) ? "leader  " : "follower";
      for (final Map.Entry<String, Timer> entry : impl.getDropWizardMetricRegistry().getTimers().entrySet()) {
        final Timer timer = entry.getValue();
        if (timer.getCount() < 50)
          continue;
        final Snapshot snapshot = timer.getSnapshot();
        final String name = entry.getKey();
        report.append(String.format("  %s %-70s n=%-7d mean %.3f ms  p99 %.3f ms%n", role,
            info.getMetricsComponentName() + "." + name.substring(name.lastIndexOf('.') + 1), timer.getCount(),
            snapshot.getMean() / 1e6, snapshot.get99thPercentile() / 1e6));
      }
    }
  }
}
