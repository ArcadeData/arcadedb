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
package com.arcadedb.database;

import com.arcadedb.log.LogManager;

import java.util.logging.Level;

/**
 * Framework-agnostic hook the engine calls to open a tracing span around a query/command execution.
 * Lives in the engine (which has Micrometer only at test scope); the server registers a
 * Micrometer/OpenTelemetry-backed implementation. The default is a no-op, so when no tracer is
 * registered the engine pays only a volatile read and a sentinel check per query - no span, no
 * allocation. Mirrors {@link QueryMetricsRecorder}: a single engine-boundary instrumentation point
 * that serves every wire protocol, with the originating protocol read from {@link ProtocolContext}.
 */
@FunctionalInterface
public interface QueryTracer {
  QueryTracer NO_OP = (protocol, database, language, type, query) -> Span.NO_OP;

  /**
   * Opens a span for an executing query/command. The returned {@link Span} must be closed when the
   * execution completes (use try-with-resources).
   *
   * @param protocol originating wire protocol (e.g. http, bolt, postgres, internal)
   * @param database database name
   * @param language query language (sql, opencypher, ...)
   * @param type     {@code query} or {@code command}
   * @param query    the query/command text (recorded as a span attribute only, never a metric tag)
   */
  Span beginQuery(String protocol, String database, String language, String type, String query);

  /**
   * Captures the tracing context of the calling thread so another thread can continue it, see {@link Holder#capture()}. The default
   * has nothing to continue.
   */
  default Handoff capture() {
    return null;
  }

  /** A tracing context taken on one thread, to be made current on another. */
  interface Handoff {
    /** Makes the context current on the calling thread until the returned scope is closed. */
    Scope attach();
  }

  /** What {@link Handoff#attach()} returns: closing it ends the attachment and restores what the thread had. */
  interface Scope extends AutoCloseable {
    Scope NO_OP = () -> {
    };

    @Override
    void close();
  }

  /**
   * Handle for an open span. Closing it ends the span; closing is idempotent and never throws. A failed execution reports its
   * exception with {@link #error(Throwable)} BEFORE closing, so the exported span carries the error status and the exception
   * (issue #11638): a span closed with no error is a success to every tracing backend.
   */
  interface Span extends AutoCloseable {
    Span NO_OP = () -> {
    };

    /** Marks the span failed with the exception the execution threw. Called before {@link #close()}; never throws. */
    default void error(final Throwable error) {
    }

    @Override
    void close();
  }

  /** Static registration + helpers, kept off the interface's public surface. */
  final class Holder {
    private static volatile QueryTracer current = NO_OP;

    private Holder() {
    }

    public static void register(final QueryTracer tracer) {
      current = tracer != null ? tracer : NO_OP;
    }

    public static QueryTracer get() {
      return current;
    }

    /**
     * Opens a span for the current execution, reading the originating protocol from
     * {@link ProtocolContext}. Returns the no-op span (zero allocation) when no tracer is registered.
     */
    public static Span begin(final String database, final String language, final String type, final String query) {
      final QueryTracer tracer = current;
      if (tracer == NO_OP)
        return Span.NO_OP;
      try {
        return tracer.beginQuery(ProtocolContext.get(), database, language, type, query);
      } catch (final RuntimeException e) {
        // the span is optional: a tracer failing to open one must never fail the query, whose callers open it outside their try
        LogManager.instance().log(Holder.class, Level.WARNING, "Error opening query tracing span", e);
        return Span.NO_OP;
      }
    }

    /**
     * The tracing context of the calling thread, for work this thread hands to another one, or {@code null} when there is none to
     * continue (no tracer registered, or no span open here). The work is a statement that does not run on the thread that received
     * the request - an asynchronous command - and without it the span of that statement starts a trace of its own instead of
     * continuing the request's.
     */
    public static Handoff capture() {
      final QueryTracer tracer = current;
      if (tracer == NO_OP)
        return null;
      try {
        return tracer.capture();
      } catch (final RuntimeException e) {
        LogManager.instance().log(Holder.class, Level.WARNING, "Error capturing the query tracing context", e);
        return null;
      }
    }

    /**
     * Makes a captured context current on the calling thread, until the returned scope is closed. A {@code null} context, or one that
     * cannot be attached, is a scope that does nothing. Neither this call nor the close of the scope it returns ever throws: the
     * caller binds the submitter's principal and protocol around the same work, on a thread that is reused, and a tracer that fails
     * must not get in the way of putting those back.
     */
    public static Scope attach(final Handoff handoff) {
      if (handoff == null)
        return Scope.NO_OP;
      try {
        final Scope scope = handoff.attach();
        if (scope == null)
          return Scope.NO_OP;
        return () -> {
          try {
            scope.close();
          } catch (final Throwable t) {
            LogManager.instance().log(Holder.class, Level.WARNING, "Error detaching the query tracing context", t);
          }
        };
      } catch (final Throwable t) {
        LogManager.instance().log(Holder.class, Level.WARNING, "Error attaching the query tracing context", t);
        return Scope.NO_OP;
      }
    }
  }
}
