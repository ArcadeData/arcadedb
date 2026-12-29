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

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.StaleIndexException;
import com.arcadedb.index.fulltext.FullTextQueryParseException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The retry rules of a read-only statement whose index is dropped or rebuilt before its first row (issue #14060): the statement is
 * planned and opened again, up to {@link StaleIndexRetryResultSet#MAX_ATTEMPTS} attempts in all, while no row has been answered, and
 * only for an index failure.
 */
class StaleIndexRetryResultSetTest extends TestHelper {
  @Test
  void anIndexFailureWhenOpeningPlansAgain() {
    final AtomicInteger opened = new AtomicInteger();
    final StaleIndexRetryResultSet rs = new StaleIndexRetryResultSet(attempt -> {
      opened.incrementAndGet();
      if (attempt == 1)
        throw new StaleIndexException("gone");
      return new Scripted(null, null, row(7));
    });

    assertThat(rs.hasNext()).isTrue();
    assertThat(rs.next().<Integer>getProperty("v")).isEqualTo(7);
    assertThat(opened.get()).isEqualTo(2);
  }

  @Test
  void anIndexFailureOnTheFirstHasNextPlansAgainAndClosesTheSpoiledResultSet() {
    final List<Scripted> opened = new ArrayList<>();
    final StaleIndexRetryResultSet rs = new StaleIndexRetryResultSet(attempt -> {
      final Scripted scripted = attempt == 1 ? new Scripted(new StaleIndexException("gone"), null) : new Scripted(null, null, row(8));
      opened.add(scripted);
      return scripted;
    });

    assertThat(rs.hasNext()).isTrue();
    assertThat(rs.next().<Integer>getProperty("v")).isEqualTo(8);
    assertThat(opened).hasSize(2);
    assertThat(opened.get(0).closed).isTrue();
    assertThat(opened.get(1).closed).isFalse();
  }

  @Test
  void anIndexFailureOnTheFirstNextPlansAgain() {
    final AtomicInteger opened = new AtomicInteger();
    final StaleIndexRetryResultSet rs = new StaleIndexRetryResultSet(attempt -> {
      opened.incrementAndGet();
      return attempt == 1 ? new Scripted(null, new StaleIndexException("gone"), row(1)) : new Scripted(null, null, row(9));
    });

    assertThat(rs.next().<Integer>getProperty("v")).isEqualTo(9);
    assertThat(opened.get()).isEqualTo(2);
  }

  @Test
  void anIndexFailureWrappedInAnotherExceptionStillPlansAgain() {
    final AtomicInteger opened = new AtomicInteger();
    final StaleIndexRetryResultSet rs = new StaleIndexRetryResultSet(attempt -> {
      opened.incrementAndGet();
      return attempt == 1 ? new Scripted(new CommandExecutionException("wrapped", new StaleIndexException("gone")), null)
          : new Scripted(null, null, row(3));
    });

    assertThat(rs.hasNext()).isTrue();
    assertThat(opened.get()).isEqualTo(2);
  }

  @Test
  void theStatementGetsThreeAttemptsInAllAndThenKeepsTheException() {
    final AtomicInteger opened = new AtomicInteger();
    final StaleIndexException last = new StaleIndexException("still gone");
    final IntFunction<ResultSet> opener = attempt -> {
      opened.incrementAndGet();
      return new Scripted(attempt == 3 ? last : new StaleIndexException("gone " + attempt), null);
    };

    final StaleIndexRetryResultSet rs = new StaleIndexRetryResultSet(opener);
    assertThatThrownBy(rs::hasNext).isSameAs(last);
    assertThat(opened.get()).isEqualTo(StaleIndexRetryResultSet.MAX_ATTEMPTS);
  }

  /**
   * Issue #15397: the last attempt is planned and read without the key indexes, the earlier ones with them, and the scope is left
   * once each call returns.
   */
  @Test
  void onlyTheLastAttemptIsOpenedAndReadWithoutKeyIndexes() {
    final List<Boolean> openedWithout = new ArrayList<>();
    final List<Boolean> readWithout = new ArrayList<>();
    final StaleIndexRetryResultSet rs = new StaleIndexRetryResultSet(attempt -> {
      openedWithout.add(WithoutKeyIndexes.isActive());
      if (attempt == 1)
        throw new StaleIndexException("gone when opened");
      if (attempt == 2)
        return new Scripted(new StaleIndexException("gone when read"), null) {
          @Override
          public boolean hasNext() {
            readWithout.add(WithoutKeyIndexes.isActive());
            return super.hasNext();
          }
        };
      return new Scripted(null, null, row(4)) {
        @Override
        public boolean hasNext() {
          readWithout.add(WithoutKeyIndexes.isActive());
          return super.hasNext();
        }

        @Override
        public Result next() {
          readWithout.add(WithoutKeyIndexes.isActive());
          return super.next();
        }
      };
    });
    assertThat(WithoutKeyIndexes.isActive()).isFalse();

    assertThat(rs.hasNext()).isTrue();
    assertThat(WithoutKeyIndexes.isActive()).isFalse();
    assertThat(rs.next().<Integer>getProperty("v")).isEqualTo(4);
    assertThat(rs.hasNext()).isFalse();
    assertThat(WithoutKeyIndexes.isActive()).isFalse();

    assertThat(openedWithout).containsExactly(false, false, true);
    assertThat(readWithout).containsExactly(false, true, true, true);
  }

  /** Issue #15397: a last attempt that is refused all the same keeps its exception, and leaves the scope. */
  @Test
  void aLastAttemptStillRefusedLeavesTheScope() {
    assertThatThrownBy(() -> new StaleIndexRetryResultSet(attempt -> {
      throw new StaleIndexException("gone " + attempt);
    })).hasMessage("gone 3");
    assertThat(WithoutKeyIndexes.isActive()).isFalse();

    final StaleIndexRetryResultSet rs = new StaleIndexRetryResultSet(attempt -> new Scripted(new StaleIndexException("full-text gone"), null));
    assertThatThrownBy(rs::hasNext).hasMessage("full-text gone");
    assertThat(WithoutKeyIndexes.isActive()).isFalse();
  }

  @Test
  void aRefusalWhenOpeningIsAlsoLimitedToThreeAttempts() {
    final AtomicInteger opened = new AtomicInteger();

    assertThatThrownBy(() -> new StaleIndexRetryResultSet(attempt -> {
      opened.incrementAndGet();
      throw new StaleIndexException("gone " + attempt);
    })).isInstanceOf(StaleIndexException.class).hasMessage("gone 3");
    assertThat(opened.get()).isEqualTo(StaleIndexRetryResultSet.MAX_ATTEMPTS);
  }

  @Test
  void aFailureAfterTheFirstAnsweredRowIsNotPlannedAgain() {
    final AtomicInteger opened = new AtomicInteger();
    final StaleIndexException stale = new StaleIndexException("gone midway");
    final Scripted[] first = new Scripted[1];
    final StaleIndexRetryResultSet rs = new StaleIndexRetryResultSet(attempt -> {
      opened.incrementAndGet();
      first[0] = new Scripted(null, null, row(1), row(2));
      return first[0];
    });

    assertThat(rs.next().<Integer>getProperty("v")).isEqualTo(1);
    first[0].nextFailure = stale;
    assertThatThrownBy(rs::next).isSameAs(stale);
    assertThat(opened.get()).isEqualTo(1);
  }

  @Test
  void anExceptionThatIsNotAnIndexFailureIsNotRetried() {
    final AtomicInteger opened = new AtomicInteger();
    final IllegalStateException other = new IllegalStateException("not an index failure");
    final StaleIndexRetryResultSet rs = new StaleIndexRetryResultSet(attempt -> {
      opened.incrementAndGet();
      return new Scripted(other, null);
    });

    assertThatThrownBy(rs::hasNext).isSameAs(other);
    assertThat(opened.get()).isEqualTo(1);

    assertThatThrownBy(() -> new StaleIndexRetryResultSet(attempt -> {
      opened.incrementAndGet();
      throw other;
    })).isSameAs(other);
    assertThat(opened.get()).isEqualTo(2);
  }

  @Test
  void anIndexExceptionThatIsNotStaleIsRetriedToo() {
    // any IndexException met before the first row plans again, as a SQL SELECT does
    final AtomicInteger opened = new AtomicInteger();
    final StaleIndexRetryResultSet rs = new StaleIndexRetryResultSet(attempt -> {
      opened.incrementAndGet();
      return attempt == 1 ? new Scripted(new IndexException("rebuilding"), null) : new Scripted(null, null, row(5));
    });

    assertThat(rs.hasNext()).isTrue();
    assertThat(opened.get()).isEqualTo(2);
  }

  @Test
  void aFullTextQueryThatDoesNotParseIsNotRetried() {
    // the caller's mistake: every attempt would plan and run the statement only to meet it again
    final AtomicInteger opened = new AtomicInteger();
    final FullTextQueryParseException parseFailure = new FullTextQueryParseException("unbalanced quote");
    final StaleIndexRetryResultSet rs = new StaleIndexRetryResultSet(attempt -> {
      opened.incrementAndGet();
      return new Scripted(new CommandExecutionException("wrapped", parseFailure), null);
    });

    assertThatThrownBy(rs::hasNext).hasCause(parseFailure);
    assertThat(opened.get()).isEqualTo(1);

    assertThatThrownBy(() -> new StaleIndexRetryResultSet(attempt -> {
      opened.incrementAndGet();
      throw parseFailure;
    })).isSameAs(parseFailure);
    assertThat(opened.get()).isEqualTo(2);
  }

  @Test
  void aFailureToCloseTheSpoiledResultSetDoesNotHideTheRetry() {
    final StaleIndexException stale = new StaleIndexException("gone");
    final IllegalStateException closeFailure = new IllegalStateException("close failed");
    final StaleIndexRetryResultSet rs = new StaleIndexRetryResultSet(attempt -> {
      if (attempt == 1) {
        final Scripted spoiled = new Scripted(stale, null);
        spoiled.closeFailure = closeFailure;
        return spoiled;
      }
      return new Scripted(null, null, row(6));
    });

    assertThat(rs.hasNext()).isTrue();
    assertThat(stale.getSuppressed()).containsExactly(closeFailure);
  }

  @Test
  void aReadOnlyStatementIsWrappedAndAWriteIsNot() {
    database.getSchema().createVertexType("W");
    try (final ResultSet read = database.query("opencypher", "MATCH (n:W) RETURN n")) {
      assertThat((Object) read).isInstanceOf(StaleIndexRetryResultSet.class);
    }
    try (final ResultSet write = database.command("opencypher", "CREATE (:W)")) {
      assertThat((Object) write).isNotInstanceOf(StaleIndexRetryResultSet.class);
    }
  }

  private static Result row(final int value) {
    final ResultInternal result = new ResultInternal();
    result.setProperty("v", value);
    return result;
  }

  /** A result set that fails as told, then answers its rows. */
  private static class Scripted implements ResultSet {
    private final RuntimeException hasNextFailure;
    private       RuntimeException nextFailure;
    private       RuntimeException closeFailure;
    private final Iterator<Result> rows;
    private       boolean          closed;

    Scripted(final RuntimeException hasNextFailure, final RuntimeException nextFailure, final Result... rows) {
      this.hasNextFailure = hasNextFailure;
      this.nextFailure = nextFailure;
      this.rows = List.of(rows).iterator();
    }

    @Override
    public boolean hasNext() {
      if (hasNextFailure != null)
        throw hasNextFailure;
      return rows.hasNext();
    }

    @Override
    public Result next() {
      if (nextFailure != null)
        throw nextFailure;
      return rows.next();
    }

    @Override
    public void close() {
      closed = true;
      if (closeFailure != null)
        throw closeFailure;
    }
  }
}
