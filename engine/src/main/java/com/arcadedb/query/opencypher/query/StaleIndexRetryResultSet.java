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
package com.arcadedb.query.opencypher.query;

import com.arcadedb.exception.CauseChain;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.fulltext.FullTextQueryParseException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.facet.FacetResults;
import com.arcadedb.query.sql.executor.ExecutionPlan;
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.Optional;
import java.util.function.IntFunction;
import java.util.logging.Level;

/**
 * The rows of a read-only openCypher statement, planned and run again when the index its plan reads is dropped, rebuilt or replaced
 * by a concurrent DDL before the statement has answered a row (the Cypher counterpart of what a SQL SELECT does, issues #9331 and
 * #9615: any {@link IndexException} met before the first row plans the statement again). The request was fine and the same statement
 * run again succeeds, so answering the {@link com.arcadedb.index.StaleIndexException} of the first attempt would be a server error
 * (HTTP 500) for a read that no one did wrong. A statement that has already answered a row cannot start over, and keeps the
 * exception.
 * <p>
 * The last of the {@link #MAX_ATTEMPTS} attempts is planned and read {@link WithoutKeyIndexes without the key indexes} of the labels
 * it reads (issue #15397, as SQL does since issue #9615): a DDL that keeps dropping and creating an index can take it away from every
 * attempt planned on it, and a label scan filtered by the predicate answers the same rows with no index to lose. Only an index such
 * a scan cannot stand in for (a full-text or a vector one) can still refuse that attempt, and the statement then keeps the exception.
 * <p>
 * Used for a read-only statement only: a write has no plan to run again halfway through, as it may already have written.
 */
final class StaleIndexRetryResultSet implements ResultSet {
  /** How many attempts in all a statement gets, the first one included. */
  static final int MAX_ATTEMPTS = 3;

  private final IntFunction<ResultSet> opener;
  private       ResultSet              delegate;
  private       int                    attempt = 1;
  private       boolean                rowAnswered;

  /**
   * @param opener plans the statement afresh (the plan of the first attempt may be one a DDL has outdated) and opens its result
   *               set, given the number of the attempt, from 1
   */
  StaleIndexRetryResultSet(final IntFunction<ResultSet> opener) {
    this.opener = opener;
    this.delegate = open();
  }

  /** Opens the result set of the current attempt, and of the next ones while the opening itself is refused by an index failure. */
  private ResultSet open() {
    while (true) {
      final boolean withoutKeyIndexes = isLastAttempt();
      if (withoutKeyIndexes)
        WithoutKeyIndexes.enter();
      try {
        return opener.apply(attempt);
      } catch (final RuntimeException e) {
        startNextAttempt(e);
      } finally {
        if (withoutKeyIndexes)
          WithoutKeyIndexes.exit();
      }
    }
  }

  /**
   * Whether the current attempt is the last one, which plans and reads the statement without the key indexes of its labels: the
   * indexes are picked while the rows are read too (a node step, a pattern comprehension, a nested statement), so every read of the
   * rows of that attempt runs in the scope, not only its planning.
   */
  private boolean isLastAttempt() {
    return attempt >= MAX_ATTEMPTS;
  }

  /**
   * Counts the next attempt when {@code e} is an index failure met before the first row and there is one left; throws {@code e}
   * otherwise. A full-text query text that does not parse is the caller's mistake, which every attempt would repeat, so it is not
   * one.
   */
  private void startNextAttempt(final RuntimeException e) {
    final IndexException indexFailure = CauseChain.find(e, IndexException.class);
    if (indexFailure == null || indexFailure instanceof FullTextQueryParseException || rowAnswered || isLastAttempt())
      throw e;
    ++attempt;
    // The last attempt reads the labels without their key indexes: a scan, worth a warning to an operator
    LogManager.instance().log(this, isLastAttempt() ? Level.WARNING : Level.INFO,
        "Planning the statement again (attempt %d%s), its index was dropped or rebuilt: %s", null, attempt,
        isLastAttempt() ? ", without the key indexes of its labels (a scan)" : "", indexFailure.getMessage());
  }

  @Override
  public boolean hasNext() {
    while (true) {
      final boolean withoutKeyIndexes = isLastAttempt();
      if (withoutKeyIndexes)
        WithoutKeyIndexes.enter();
      try {
        return delegate.hasNext();
      } catch (final RuntimeException e) {
        retryOrThrow(e);
      } finally {
        if (withoutKeyIndexes)
          WithoutKeyIndexes.exit();
      }
    }
  }

  @Override
  public Result next() {
    while (true) {
      final boolean withoutKeyIndexes = isLastAttempt();
      if (withoutKeyIndexes)
        WithoutKeyIndexes.enter();
      try {
        final Result row = delegate.next();
        // Set only once a row is handed out: a failure of next() after hasNext() answered true has handed out nothing yet, so it retries
        rowAnswered = true;
        return row;
      } catch (final RuntimeException e) {
        retryOrThrow(e);
      } finally {
        if (withoutKeyIndexes)
          WithoutKeyIndexes.exit();
      }
    }
  }

  /** Runs the statement again from the start when {@code e} is an index failure met before the first row; throws {@code e} otherwise. */
  private void retryOrThrow(final RuntimeException e) {
    startNextAttempt(e);
    try {
      delegate.close();
    } catch (final RuntimeException closeFailure) {
      // The stale index is the reason for the retry, not the close of the result set it spoiled
      e.addSuppressed(closeFailure);
    }
    delegate = open();
  }

  @Override
  public void close() {
    delegate.close();
  }

  @Override
  public void reset() {
    delegate.reset();
  }

  @Override
  public Optional<ExecutionPlan> getExecutionPlan() {
    return delegate.getExecutionPlan();
  }

  @Override
  public Optional<QueryStatistics> getStatistics() {
    return delegate.getStatistics();
  }

  @Override
  public FacetResults getFacets() {
    return delegate.getFacets();
  }

  @Override
  public int getStatementLimit() {
    return delegate.getStatementLimit();
  }
}
