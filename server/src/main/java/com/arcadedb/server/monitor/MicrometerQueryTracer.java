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

import com.arcadedb.database.QueryTracer;
import com.arcadedb.log.LogManager;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;

import java.util.logging.Level;

/**
 * Server-side {@link QueryTracer} that opens a span-only Micrometer {@link Observation}
 * ({@code arcadedb.query}) on the shared {@link ObservationRegistry} for every query/command at the
 * engine boundary - so all wire protocols emit spans from one instrumentation point. Low-cardinality
 * tags carry {@code protocol/db/language/type}; the query text is a high-cardinality span attribute
 * only (never a metric tag). When the optional tracing plugin has not attached a tracer the registry
 * is a no-op, so this opens nothing and allocates nothing. Latency metrics stay on the dedicated
 * {@code arcadedb.query.duration} timer ({@link MicrometerQueryMetricsRecorder}).
 */
public final class MicrometerQueryTracer implements QueryTracer {
  private final ObservationRegistry observationRegistry;

  public MicrometerQueryTracer(final ObservationRegistry observationRegistry) {
    this.observationRegistry = observationRegistry;
  }

  @Override
  public Span beginQuery(final String protocol, final String database, final String language, final String type,
      final String query) {
    // No tracer attached -> no handlers -> skip entirely (zero allocation on the hot path).
    if (observationRegistry.isNoop())
      return Span.NO_OP;

    final Observation observation = Observation.createNotStarted("arcadedb.query", observationRegistry)
        .lowCardinalityKeyValue("protocol", protocol != null ? protocol : "internal")
        .lowCardinalityKeyValue("db", database != null ? database : "none")
        // Bounded through the same helper the RED timer uses: "low cardinality" is a promise to whatever
        // handler is attached - one of which may turn these keys into meter tags - and the language is
        // client-supplied, so the promise has to be enforced rather than assumed (issue #7122).
        .lowCardinalityKeyValue("language", MicrometerQueryMetricsRecorder.languageTag(language))
        .lowCardinalityKeyValue("type", type != null ? type : "query")
        .highCardinalityKeyValue("db.statement", query != null ? query : "");
    observation.start();
    return new ObservedSpan(observation, observation.openScope());
  }

  /**
   * The observation open on the calling thread (the one of the HTTP request that submits an asynchronous command), reopened as the
   * current one on the thread that runs the work. The span of that work then has it as its parent, in the request's trace, and is
   * sampled as the request was. The observation may have been stopped by then - the request answered 202 and returned - which a
   * scope can still be opened on: the span it carries is an ended span the child only needs for its ids.
   */
  @Override
  public Handoff capture() {
    if (observationRegistry.isNoop())
      return null;

    final Observation current = observationRegistry.getCurrentObservation();
    if (current == null || current.isNoop())
      return null;

    return () -> {
      final Observation.Scope scope = current.openScope();
      return () -> {
        // As for the span below: a failure detaching the optional context must never disturb the thread that ran the command.
        try {
          scope.close();
        } catch (final Throwable t) {
          LogManager.instance().log(MicrometerQueryTracer.class, Level.WARNING, "Error closing the query tracing handoff scope", t);
        }
      };
    };
  }

  /**
   * The span of one execution. A failure is recorded on the observation before it stops (issue #11638): the tracing handler turns
   * it into the ERROR status and the exception event of the exported span, which a span stopped with no error never carries.
   */
  private static final class ObservedSpan implements Span {
    private final Observation       observation;
    private final Observation.Scope scope;

    private ObservedSpan(final Observation observation, final Observation.Scope scope) {
      this.observation = observation;
      this.scope = scope;
    }

    @Override
    public void error(final Throwable error) {
      try {
        observation.error(error);
      } catch (final Throwable t) {
        LogManager.instance().log(this, Level.WARNING, "Error recording the failure on the query tracing observation", t);
      }
    }

    @Override
    public void close() {
      // A failure finalizing the optional span must never disturb the query path.
      try {
        scope.close();
      } catch (final Throwable t) {
        LogManager.instance().log(this, Level.WARNING, "Error closing query tracing scope", t);
      }
      try {
        observation.stop();
      } catch (final Throwable t) {
        LogManager.instance().log(this, Level.WARNING, "Error stopping query tracing observation", t);
      }
    }
  }
}
