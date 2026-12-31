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
package com.arcadedb.server.http.ws;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.event.AfterRecordCreateListener;
import com.arcadedb.event.AfterRecordDeleteListener;
import com.arcadedb.event.AfterRecordUpdateListener;
import com.arcadedb.log.LogManager;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;

final public class DatabaseEventWatcherThread extends Thread {
  private final    WebSocketEventBus               eventBus;
  private final    ArrayBlockingQueue<ChangeEvent> eventQueue;
  private final    Database                        database;
  private volatile boolean                         running = true;
  private final    WebSocketEventListener          listener;

  public DatabaseEventWatcherThread(final WebSocketEventBus eventBus, final Database database, final int queueSize) {
    super("WS-Events-" + database.getName());
    this.eventBus = eventBus;
    this.eventQueue = new ArrayBlockingQueue<>(queueSize);
    this.database = database;
    this.listener = new WebSocketEventListener(this);

    this.database.getEvents()
        .registerListener((AfterRecordCreateListener) listener)
        .registerListener((AfterRecordUpdateListener) listener)
        .registerListener((AfterRecordDeleteListener) listener);
  }

  /**
   * Whether this watcher listens on {@code candidate}: the same embedded instance, whatever wraps it. The HA plugin re-wraps a
   * registered database without opening a new one, and its listeners stay where they are (issue #10801). A watcher whose thread
   * ended listens on nothing: it unregistered its listeners on the way out, so it is not one to keep for a subscriber.
   */
  public boolean isWatching(final DatabaseInternal candidate) {
    return running && isAlive() && embeddedOf(database) == candidate.getEmbedded();
  }

  private static Database embeddedOf(final Database database) {
    return database instanceof DatabaseInternal internal ? internal.getEmbedded() : database;
  }

  public void push(final ChangeEvent event) {
    if (!running)
      // NOT RUNNING
      return;

    if (!this.eventQueue.offer(event)) {
      LogManager.instance()
          .log(this, Level.WARNING, "Skipping event for database %s as eventQueue is full. Consider increasing eventBusQueueSize",
              null,
              this.database.getName());
    }
  }

  /**
   * Stops accepting events, without waiting for the thread to terminate.
   * <p>
   * Split out of {@link #shutdown()} so the event bus can flip this watcher off while it still holds the
   * per-database lock (issue #6762). It used to flip it off only outside the lock, so a re-subscribe landing in that
   * gap started a SECOND watcher while this one was still running with its listeners attached, and a commit in the
   * window was enqueued on both and published twice to the same subscriber.
   */
  public void signalStop() {
    this.running = false;
  }

  /**
   * Sends the shutdown signal to the thread and waits for termination.
   * <p>
   * When invoked from the watcher thread itself (e.g. {@code publish()} cleans up the last subscriber as a zombie and
   * ends up stopping its own watcher), the wait is skipped: the {@code run()} loop unwinds and unregisters the database
   * listeners on its own as soon as it observes {@code running == false}. Awaiting here would park the thread on a latch
   * that only its own {@code run()} finally-block can count down, deadlocking it forever.
   * <p>
   * Deliberately no "already stopped, nothing to do" shortcut: {@link #signalStop()} may have run first, and returning
   * on that would skip the join this method exists for. Once the thread has died {@link #join()} returns immediately,
   * so a repeated call still costs nothing.
   * <p>
   * The wait is a {@link #join()} and not a latch counted down by {@code run()}: such a latch opens from INSIDE
   * {@code run()}, which leaves the thread still alive for the JVM's own teardown after {@code run()} returns, so
   * {@code shutdown()} could return on a watcher that was not yet terminated - roughly once in 300 calls, which is how
   * it reached CI as a flake. {@code join()} is the barrier this method's contract claims, and it also cannot hang on a
   * watcher that was constructed but never started, where a latch would have waited forever.
   */
  public void shutdown() {
    signalStop();

    if (Thread.currentThread() == this)
      return;

    try {
      join();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  @Override
  public void run() {
    try {
      while (this.running) {
        final var event = this.eventQueue.poll(500, TimeUnit.MILLISECONDS);
        if (event == null)
          continue;

        try {
          this.eventBus.publish(event);
        } catch (final RuntimeException | StackOverflowError e) {
          // ONE CHANGE THAT FAILS TO PUBLISH MUST NOT END THE CHANGE STREAM OF THE WHOLE DATABASE: IT IS DROPPED, THE NEXT ONE IS TAKEN
          LogManager.instance().log(this, Level.SEVERE, "Error while publishing a change event of database '%s'", e, database.getName());
        }
      }

    } catch (final InterruptedException ignored) { // noopengrep: interrupted-exception-swallowed - the watcher's own thread, ending
    } finally {
      // Whatever ended the loop, this watcher takes no more events and is not taken for a live one by the bus
      this.running = false;

      this.database.getEvents().unregisterListener((AfterRecordCreateListener) listener)
          .unregisterListener((AfterRecordUpdateListener) listener)
          .unregisterListener((AfterRecordDeleteListener) listener);

      eventQueue.clear();
    }
  }
}
