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
package com.arcadedb.database.async;

import com.arcadedb.TestHelper;
import com.arcadedb.database.ProtocolContext;
import com.arcadedb.database.QueryMetricsRecorder;
import com.arcadedb.database.QueryTracer;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A command submitted through the asynchronous API runs on a worker thread that has neither the {@link ProtocolContext} nor the open
 * tracing span of the thread that submitted it: the HTTP worker of a {@code POST /command} with {@code awaitResponse=false}. The
 * command was timed under protocol {@code internal} instead of {@code http}, and its span started a trace of its own instead of
 * continuing the request's, and was sampled on its own whatever the request's trace had decided.
 */
class AsyncCommandRequestContextTest extends TestHelper {
  /** The tracing context of the calling thread, standing in for a span open on it. */
  private static final ThreadLocal<String> TRACE = new ThreadLocal<>();

  private final List<String> recordedProtocols = new CopyOnWriteArrayList<>();
  private final List<String> tracedParents     = new CopyOnWriteArrayList<>();

  /** Makes the scope of the test tracer fail when it is closed, as a tracing handler that throws would. */
  private volatile boolean failOnDetach;

  @Override
  protected void beginTest() {
    database.getSchema().createDocumentType("Doc");
    // One worker: "the next task runs on the thread the previous one ran on" is then a fact, not a matter of the round robin
    database.async().setParallelLevel(1);

    QueryMetricsRecorder.Holder.register(
        (protocol, databaseName, language, type, durationNanos) -> recordedProtocols.add(type + ":" + protocol));
    QueryTracer.Holder.register(new QueryTracer() {
      @Override
      public Span beginQuery(final String protocol, final String databaseName, final String language, final String type,
          final String query) {
        tracedParents.add(type + ":" + TRACE.get());
        return Span.NO_OP;
      }

      @Override
      public Handoff capture() {
        final String parent = TRACE.get();
        return parent == null ? null : () -> {
          final String previous = TRACE.get();
          TRACE.set(parent);
          return () -> {
            if (previous == null)
              TRACE.remove();
            else
              TRACE.set(previous);
            if (failOnDetach)
              throw new IllegalStateException("the tracing handler failed while the scope was closed");
          };
        };
      }
    });
  }

  @AfterEach
  void unregister() {
    QueryMetricsRecorder.Holder.register(null);
    QueryTracer.Holder.register(null);
    ProtocolContext.clear();
    TRACE.remove();
  }

  @Test
  @Timeout(60)
  void anAsyncCommandRunsUnderTheProtocolAndTheTraceOfItsSubmitter() throws Exception {
    ProtocolContext.set("http");
    TRACE.set("request-1");
    runAsync(false, "INSERT INTO Doc SET a = 1");
    runAsync(true, "SELECT FROM Doc");

    assertThat(recordedProtocols).as("the protocol the request came in on, not the worker's").contains("command:http", "query:http")
        .doesNotContain("command:internal", "query:internal");
    assertThat(tracedParents).as("the span of the command sees the trace of the request").contains("command:request-1",
        "query:request-1").doesNotContain("command:null", "query:null");
  }

  @Test
  @Timeout(60)
  void theWorkerKeepsNothingOfTheSubmitterForTheNextCommand() throws Exception {
    ProtocolContext.set("http");
    TRACE.set("request-1");
    runAsync(false, "INSERT INTO Doc SET a = 1");

    // The next submitter is an embedded caller: no protocol (internal) and no trace. The worker is the same thread, reused
    ProtocolContext.clear();
    TRACE.remove();
    recordedProtocols.clear();
    tracedParents.clear();
    runAsync(false, "INSERT INTO Doc SET a = 2");

    assertThat(recordedProtocols).contains("command:internal").doesNotContain("command:http");
    assertThat(tracedParents).contains("command:null").doesNotContain("command:request-1");
  }

  /**
   * The tracing context is optional, the protocol and the principal bound with it are not: a tracer that fails while its scope is
   * closed must not keep them on the worker, where the next task of any kind would run under them.
   */
  @Test
  @Timeout(60)
  void aTracerFailingToDetachLeavesNothingOfTheSubmitterOnTheWorker() throws Exception {
    failOnDetach = true;
    ProtocolContext.set("http");
    TRACE.set("request-1");
    runAsync(false, "INSERT INTO Doc SET a = 1");
    assertThat(recordedProtocols).contains("command:http");

    // A task that binds no protocol of its own sees what the command left on the worker
    ProtocolContext.clear();
    TRACE.remove();
    final AtomicReference<String> protocolOnTheWorker = new AtomicReference<>();
    final AtomicReference<String> traceOnTheWorker = new AtomicReference<>("unset");
    database.async().transaction(() -> {
      protocolOnTheWorker.set(ProtocolContext.get());
      traceOnTheWorker.set(TRACE.get());
    });
    database.async().waitCompletion();

    assertThat(protocolOnTheWorker.get()).isEqualTo(ProtocolContext.INTERNAL);
    assertThat(traceOnTheWorker.get()).isNull();
  }

  private void runAsync(final boolean query, final String statement) throws Exception {
    final CountDownLatch done = new CountDownLatch(1);
    final AsyncResultsetCallback callback = new AsyncResultsetCallback() {
      @Override
      public void onComplete(final ResultSet resultset) {
        done.countDown();
      }

      @Override
      public void onError(final Exception exception) {
        done.countDown();
      }
    };
    if (query)
      database.async().query("sql", statement, callback);
    else
      database.async().command("sql", statement, callback);

    assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();
    database.async().waitCompletion();
  }
}
