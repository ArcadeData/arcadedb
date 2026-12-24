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
package com.arcadedb.server.http.handler;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.query.sql.executor.CommandTimeoutOverride;
import com.arcadedb.query.sql.executor.HeapEstimator;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapTracker;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.serializer.JsonEncodingBudget;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import io.undertow.server.HttpServerExchange;

/**
 * The heap the response of one request takes while it is built and sent, accounted to the budget the queries of every protocol share
 * ({@link GlobalConfiguration#QUERY_MAX_HEAP_RAM}).
 * <p>
 * A buffered answer is held in the heap as a tree of JSON values while its rows are serialized, as the text of the response while it
 * is rendered, and as that text and its encoded bytes while it goes out. What it takes follows the size of the rows, which the row
 * cap does not bound: a few concurrent requests for large rows would take the heap of the whole server. Charging each row as it is
 * added refuses a response that does not fit, with the error the other protocols answer (a retryable one when other queries hold the
 * budget, a plain one when this response alone is larger than all of it), before the memory of the whole response is taken.
 * <p>
 * What is added is the size of a value as it is held once; the response is held in several copies at its peak, so {@link #COPIES} times
 * that is charged. The charges reach the tracker in batches of {@link #FORWARD_BYTES}, and a response that stays below one never
 * creates it.
 * <p>
 * The rows are charged while they are serialized, through {@link #encodingBudget}. What is added already built
 * ({@link #add(JSONObject)}) must not have been serialized through it, or it is charged twice.
 * <p>
 * Not thread-safe: one request is served by one thread. Whoever builds a response closes the heap when it is gone, with
 * try-with-resources; a response that is complete hands what it holds to the exchange ({@link #holdUntilSent}), which gives it back
 * when the response has been sent: closing the heap afterwards does nothing.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class ResponseHeap implements AutoCloseable {
  /** The copies of a row held at once at the peak of a response, see the class comment. */
  public static final int  COPIES        = 3;
  /** The charge a response collects before it reaches the tracker. */
  static final        long FORWARD_BYTES = 64 * 1024;
  /** A RID in the sets that keep the elements of a graph answer apart. */
  static final        long IDENTITY_BYTES = HeapEstimator.HASH_ENTRY_BYTES + 24L;

  private final String           operation;
  private final boolean          enabled;
  private       QueryHeapTracker tracker;
  // what the response added and has not charged yet
  private       long             pending;
  // when the statement whose response this is started, for the deadline its serialization shares with it
  private       long             startedAt;
  // created with the first row serialized through it
  private       JsonEncodingBudget encodingBudget;
  // created when a serialization is large enough to be checked
  private       WorkGuard        guard;
  private       Database         database;

  /**
   * @param operation what holds the response, as the refusal names it
   */
  public ResponseHeap(final String operation) {
    this.operation = operation;
    this.enabled = QueryHeapBudget.isEnabled();
    this.startedAt = System.currentTimeMillis();
  }

  /** Whether the heap is charged at all: not while the budget is disabled. */
  public boolean isEnabled() {
    return enabled;
  }

  /**
   * What the serializers count the rows of the response against while they build their JSON. It charges this heap, so what is
   * serialized through it must not be added again; while the heap is disabled it applies its own fixed limit. A long serialization
   * also stops when the running statement is terminated, or passes the {@code arcadedb.command.timeout} of the database, counted
   * from {@link #beginStatement()}.
   *
   * @param database the database the rows come from, or {@code null} for no deadline
   */
  public JsonEncodingBudget encodingBudget(final Database database) {
    if (encodingBudget == null || database != this.database) {
      this.database = database;
      guard = null;
      encodingBudget = new JsonEncodingBudget(enabled ? bytes -> charge(bytes * COPIES) : null, this::checkStatement);
    }
    return encodingBudget;
  }

  /** Stops the work done for the response when its statement was terminated or its deadline passed, see {@link #encodingBudget}. */
  void checkStatement() {
    if (guard == null) {
      final long timeout = CommandTimeoutOverride.effectiveTimeout(database instanceof DatabaseInternal internal ? internal : null);
      final long deadline = timeout > 0 && timeout < Long.MAX_VALUE - startedAt ? startedAt + timeout : Long.MAX_VALUE;
      guard = WorkGuard.forDeadline("The serialization of the result", deadline);
    }
    guard.check();
  }

  /**
   * Another statement serves the response from here on: its serialization has a deadline of its own and obeys its own termination.
   * Creating and closing the heap do the same.
   */
  public void beginStatement() {
    guard = null;
    startedAt = System.currentTimeMillis();
  }

  /** What the response holds charged now, for {@link #giveBackTo}. */
  public long heldBytes() {
    return pending + (tracker != null ? tracker.getUsedBytes() : 0L);
  }

  /** Gives back what was charged since {@link #heldBytes()} answered {@code bytes}: the part of the response built since is dropped. */
  public void giveBackTo(final long bytes) {
    long excess = heldBytes() - bytes;
    if (excess <= 0)
      return;
    final long notForwarded = Math.min(pending, excess);
    pending -= notForwarded;
    excess -= notForwarded;
    if (excess > 0)
      tracker.release(excess);
  }

  /**
   * Accounts a JSON object added to the response.
   *
   * @throws QueryHeapBudgetExceededException when the queries running now hold too much of the budget for the response to grow
   * @throws HeapLimitExceededException       when the response alone needs more than the whole budget
   */
  public void add(final JSONObject json) {
    if (enabled)
      charge(HeapEstimator.estimateJson(json) * COPIES);
  }

  /** Accounts a JSON array added to the response, see {@link #add(JSONObject)}. */
  public void add(final JSONArray json) {
    if (enabled)
      charge(HeapEstimator.estimateJson(json) * COPIES);
  }

  /** Accounts a row held as it is, until the response is gone: the rows a detailed profile drains before it serializes them. */
  public void add(final Result row) {
    if (enabled)
      charge(HeapEstimator.estimate(row));
  }

  /** Accounts the identity of a graph element kept to tell it from the others of the response. */
  public void addIdentity() {
    if (enabled)
      charge(IDENTITY_BYTES);
  }

  /**
   * The response is complete and goes out as {@code bytes} of text and encoded bytes: the heap holds that instead of the rows that made
   * it up, charging the difference when it held less, and gives it back when the exchange completes, whoever ends it. A client that
   * reads slowly holds the text of the response for as long as it takes. The heap is then no longer this one's to give back.
   *
   * @throws QueryHeapBudgetExceededException when the queries running now hold too much of the budget for the response to be held
   * @throws HeapLimitExceededException       when the response alone is larger than the whole budget
   */
  public void holdUntilSent(final long bytes, final HttpServerExchange exchange) {
    if (!enabled)
      return;
    pending = 0L;
    final long held = tracker != null ? tracker.getUsedBytes() : 0L;
    if (held > bytes)
      tracker.release(held - bytes);
    else if (held < bytes)
      charge(bytes - held);
    // what is still below a batch is part of the response too, once there is a tracker to hold it
    if (tracker != null && pending > 0)
      forward();

    final QueryHeapTracker handedOver = tracker;
    pending = 0L;
    if (handedOver == null)
      return;
    tracker = null;
    exchange.addExchangeCompleteListener((completed, next) -> {
      try {
        handedOver.close();
      } finally {
        next.proceed();
      }
    });
  }

  /** Gives back to the budget everything this response was charged, ready for the next one. Idempotent. */
  @Override
  public void close() {
    pending = 0L;
    beginStatement();
    if (tracker != null)
      tracker.close();
  }

  private void charge(final long bytes) {
    pending += bytes;
    if (pending >= FORWARD_BYTES)
      forward();
  }

  private void forward() {
    if (tracker == null)
      tracker = new QueryHeapTracker();
    // kept as pending until the tracker took it: a refused charge leaves what was added before still counted, for giveBackTo
    tracker.charge(pending, operation);
    pending = 0L;
  }
}
