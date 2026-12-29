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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.opencypher.procedures.periodic;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.RunningQueryRegistry;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.security.SecurityDatabaseUser;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;

/**
 * The registry of the named background jobs of {@code apoc.periodic.submit}, {@code repeat} and {@code countdown} (issue #14009), one set of jobs per database.
 * <p>
 * <b>Where a job runs.</b> A single JVM-wide daemon timer thread only HANDS a due job to {@link PeriodicJobPool}, which runs it: the timer never runs a statement, so a slow
 * job cannot delay the others. The next run of a repeating job is scheduled by the run that just ended (APOC's fixed delay, and its {@code countdown} does the same), so a job is
 * never queued twice and a slow statement never piles runs up.
 * <p>
 * <b>Whose privileges.</b> The statement is wrapped with {@link com.arcadedb.database.CallerUser#bind} on the thread of the call, so it runs as the user that submitted it, with
 * the permission checks of every other statement of that user. A job is owned by that user: another user neither lists, cancels nor replaces it (a server administrator, and an
 * embedded caller with no user at all, see every job).
 * <p>
 * <b>Limits.</b> The jobs of a database are capped ({@code arcadedb.opencypher.periodic.maxJobs}, a finished job gives its place to a new one), and a rate or a delay below
 * {@code arcadedb.opencypher.periodic.minRateSeconds} is refused.
 * <p>
 * <b>Lifecycle.</b> The jobs of a database are cancelled when it closes ({@code DB_CLOSING}, which a server shutdown reaches by closing its databases), and a run that finds its
 * database closed ends the job. As in APOC, a run that throws ends the job (a repeating job stops repeating) and a cancel never interrupts a run that is under way.
 * <p>
 * <b>Running statements.</b> When the call that started the job is listed among the running statements of a server, each run of the job is too, under an entry of its own:
 * a terminated run ends the job. The jobs of a user that is removed from the server are cancelled ({@link #cancelJobsOf}).
 */
public final class PeriodicJobs {
  /** The jobs of every open database that has any, by database path. */
  private static final ConcurrentHashMap<String, DatabaseJobs> DATABASES = new ConcurrentHashMap<>();

  private PeriodicJobs() {
  }

  /** The JVM-wide timer: a daemon thread that exists only while a job is waiting, and only hands due jobs to the pool. */
  private static final class Timer {
    static final ScheduledThreadPoolExecutor INSTANCE = create();

    private static ScheduledThreadPoolExecutor create() {
      final ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(1, runnable -> {
        final Thread thread = new Thread(runnable, "ArcadeDB-PeriodicJobTimer");
        thread.setDaemon(true);
        return thread;
      });
      timer.setRemoveOnCancelPolicy(true);
      timer.setKeepAliveTime(60L, TimeUnit.SECONDS);
      timer.allowCoreThreadTimeOut(true);
      return timer;
    }
  }

  /** What a job does on each run: answers whether it runs again, after the interval of the job. */
  @FunctionalInterface
  public interface Run {
    boolean run() throws Exception;
  }

  /** One background job. */
  public static final class Job {
    private final String            name;
    private final String            owner;
    private final long              delay;
    private final long              rate;
    private final DatabaseInternal  database;
    private final Run               body;
    private final long              intervalSeconds;
    /** The entry of the statement that started the job, from which the ones of its runs are opened, or null when it had none. */
    private final RunningQuery      submitter;
    private volatile boolean        done;
    private volatile boolean        cancelled;
    private volatile ScheduledFuture<?> timer;
    /** The entry of the run under way, or null. */
    private volatile RunningQuery   running;

    private Job(final DatabaseInternal database, final String name, final String owner, final long delay, final long rate, final long intervalSeconds, final Run body) {
      this.database = database;
      this.name = name;
      this.owner = owner;
      this.delay = delay;
      this.rate = rate;
      this.intervalSeconds = intervalSeconds;
      this.body = body;
      this.submitter = RunningQuery.current();
    }

    public ResultInternal toResult() {
      final ResultInternal row = new ResultInternal();
      row.setProperty("name", name);
      row.setProperty("delay", delay);
      row.setProperty("rate", rate);
      row.setProperty("done", done);
      row.setProperty("cancelled", cancelled);
      return row;
    }

    private void start(final long initialDelaySeconds) {
      timer = Timer.INSTANCE.schedule(this::due, initialDelaySeconds, TimeUnit.SECONDS);
    }

    /** On the timer thread: hands the run to the pool. */
    private void due() {
      if (cancelled)
        return;
      PeriodicJobPool.getInstance().run(this::runOnce);
    }

    private void runOnce() {
      if (cancelled)
        return;
      if (!database.isOpen()) {
        done = true;
        return;
      }
      boolean again = false;
      try (final RunningQuery entry = submitter != null ? submitter.openDetached() : null;
          final RunningQuery.Binding ignored = entry != null ? entry.bind() : null) {
        if (entry != null) {
          // Published before the job is found cancelled or not: cancelForUserRemoval() writes and reads the two the other way round
          running = entry;
          entry.checkNotTerminated("the background job");
        }
        if (cancelled)
          return;
        again = body.run() && (entry == null || !entry.isTerminated());
      } catch (final Throwable e) {
        // As APOC: a run that throws ends the job
        LogManager.instance().log(this, Level.WARNING, "The background job '%s' of database '%s' failed and ends: %s", null, name, database.getName(), e.getMessage());
      } finally {
        running = null;
      }
      if (!again || cancelled || !database.isOpen()) {
        done = true;
        return;
      }
      timer = Timer.INSTANCE.schedule(this::due, intervalSeconds, TimeUnit.SECONDS);
      // a cancel that came between the check above and the schedule must not leave the run scheduled
      if (cancelled)
        timer.cancel(false);
    }

    private void cancel() {
      cancelled = true;
      final ScheduledFuture<?> future = timer;
      if (future != null)
        future.cancel(false);
    }

    /** {@link #cancel()}, and stops the run under way: it may have started after the user was removed, and its entry with it. */
    private void cancelForUserRemoval() {
      cancel();
      final RunningQuery entry = running;
      if (entry != null)
        entry.terminateForUserRemoval();
    }
  }

  private static final class DatabaseJobs {
    final ConcurrentHashMap<String, Job> jobs = new ConcurrentHashMap<>();
    Callable<Void> closing;
  }

  /**
   * Starts a job, replacing the job of the same name (cancelled unless it is done).
   *
   * @param database        the database the job belongs to
   * @param name            the name of the job
   * @param delay           the delay the job reports, in seconds (every job runs for the first time at once, as in APOC)
   * @param rate            the rate the job reports, in seconds
   * @param intervalSeconds the wait between the end of a run and the next one, when the run asks for another
   * @param body            what a run does
   *
   * @return the job, already scheduled
   */
  public static Job start(final DatabaseInternal database, final String name, final long delay, final long rate, final long intervalSeconds, final Run body) {
    final SecurityDatabaseUser user = currentUser(database);
    final String owner = user != null ? user.getName() : null;
    final DatabaseJobs forDatabase = jobsOf(database);
    final Job job = new Job(database, name, owner, delay, rate, intervalSeconds, body);
    synchronized (forDatabase) {
      final Job previous = forDatabase.jobs.get(name);
      if (previous != null && !previous.done && !canSee(database, previous))
        throw new CommandExecutionException("A background job named '" + name + "' belongs to another user");
      if (previous == null && forDatabase.jobs.size() >= maxJobs()) {
        forDatabase.jobs.values().removeIf(existing -> existing.done);
        if (forDatabase.jobs.size() >= maxJobs())
          throw new CommandExecutionException("Too many background jobs in database '" + database.getName() + "': at most "
              + maxJobs() + " (" + GlobalConfiguration.OPENCYPHER_PERIODIC_MAX_JOBS.getKey() + "), cancel one with apoc.periodic.cancel");
      }
      if (previous != null && !previous.done)
        previous.cancel();
      forDatabase.jobs.put(name, job);
      job.start(0L);
    }
    return job;
  }

  /** The jobs of the database the calling user may see, in the order of their names. */
  public static List<Job> list(final DatabaseInternal database) {
    final DatabaseJobs forDatabase = DATABASES.get(database.getDatabasePath());
    final List<Job> result = new ArrayList<>();
    if (forDatabase == null)
      return result;
    for (final Job job : forDatabase.jobs.values())
      if (canSee(database, job))
        result.add(job);
    result.sort((a, b) -> a.name.compareTo(b.name));
    return result;
  }

  /** Cancels and forgets the job of this name, when the calling user may see it; answers it, or null. */
  public static Job cancel(final DatabaseInternal database, final String name) {
    final DatabaseJobs forDatabase = DATABASES.get(database.getDatabasePath());
    if (forDatabase == null)
      return null;
    synchronized (forDatabase) {
      final Job job = forDatabase.jobs.get(name);
      if (job == null || !canSee(database, job))
        return null;
      forDatabase.jobs.remove(name);
      job.cancel();
      return job;
    }
  }

  /**
   * Cancels and forgets the jobs {@code owner} started through the server that owns {@code registry}, in every database. A run that is under way is
   * terminated too, whenever it started.
   *
   * @param startedBefore a reading of {@link System#nanoTime()}: a job started by a later statement is left alone, it may belong to a user created since under the same name
   *
   * @return how many jobs were cancelled
   */
  public static int cancelJobsOf(final RunningQueryRegistry registry, final String owner, final long startedBefore) {
    int cancelled = 0;
    for (final DatabaseJobs forDatabase : DATABASES.values())
      synchronized (forDatabase) {
        for (final Iterator<Job> jobs = forDatabase.jobs.values().iterator(); jobs.hasNext(); ) {
          final Job job = jobs.next();
          if (!owner.equals(job.owner) || job.submitter == null || job.submitter.getRegistry() != registry || job.submitter.isOpenedAfter(startedBefore))
            continue;
          jobs.remove();
          job.cancelForUserRemoval();
          ++cancelled;
        }
      }
    return cancelled;
  }

  /** The number of jobs the database at this path holds, finished ones included. */
  public static int activeJobs(final String databasePath) {
    final DatabaseJobs forDatabase = DATABASES.get(databasePath);
    return forDatabase == null ? 0 : forDatabase.jobs.size();
  }

  /** The smallest rate or delay a job accepts, in seconds. */
  public static long minRateSeconds() {
    return Math.max(0, GlobalConfiguration.OPENCYPHER_PERIODIC_MIN_RATE_SECONDS.getValueAsInteger());
  }

  private static int maxJobs() {
    return Math.max(1, GlobalConfiguration.OPENCYPHER_PERIODIC_MAX_JOBS.getValueAsInteger());
  }

  /** A job is seen by its owner, by a server administrator and by an embedded caller with no user. */
  private static boolean canSee(final DatabaseInternal database, final Job job) {
    final SecurityDatabaseUser user = currentUser(database);
    return user == null || user.isServerAdministrator() || (job.owner != null && job.owner.equals(user.getName()));
  }

  private static SecurityDatabaseUser currentUser(final DatabaseInternal database) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    return context != null ? context.getCurrentUser() : null;
  }

  private static DatabaseJobs jobsOf(final DatabaseInternal database) {
    final String path = database.getDatabasePath();
    final DatabaseJobs existing = DATABASES.get(path);
    if (existing != null)
      return existing;
    synchronized (DATABASES) {
      return DATABASES.computeIfAbsent(path, key -> {
        final DatabaseJobs created = new DatabaseJobs();
        created.closing = () -> {
          DATABASES.remove(key, created);
          for (final Job job : created.jobs.values())
            job.cancel();
          created.jobs.clear();
          return null;
        };
        database.getEmbedded().registerCallback(DatabaseInternal.CALLBACK_EVENT.DB_CLOSING, created.closing);
        return created;
      });
    }
  }

  /** What a run of a job does with the rows its statement answers, and whether the job runs again. */
  enum Mode {
    /** {@code submit}: the rows are dropped and the job ends. */
    ONCE,
    /** {@code repeat}: the rows are dropped and the job runs again, always. */
    REPEAT,
    /** {@code countdown}: the statement answers a number, the job runs again while it is above zero. */
    COUNTDOWN
  }

  /** One run: the statement in a transaction of its own, rolled back when it fails. */
  static Run statementRun(final Database database, final String statement, final Map<String, Object> params, final Mode mode, final String procedure) {
    return () -> {
      database.begin();
      try {
        final long answered = PeriodicCommit.consumeRows(database, statement, params, procedure, mode == Mode.COUNTDOWN);
        database.commit();
        return mode == Mode.REPEAT || (mode == Mode.COUNTDOWN && answered > 0);
      } catch (final Throwable e) {
        if (database.isTransactionActive())
          database.rollback();
        throw e;
      }
    };
  }
}
