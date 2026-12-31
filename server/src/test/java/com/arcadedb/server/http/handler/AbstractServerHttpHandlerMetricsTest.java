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

import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.server.FakeArcadeDBServer;
import com.arcadedb.server.ServerDatabase;
import com.arcadedb.server.monitor.DroppedDatabaseMetrics;
import com.arcadedb.server.monitor.MicrometerQueryMetricsRecorder;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.undertow.server.HttpServerExchange;
import io.undertow.util.PathTemplateMatch;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for the bounded HTTP RED-metric plumbing in {@link AbstractServerHttpHandler} (issue #5025):
 * the {@code path} tag must never carry the raw client URI, and the timers must be resolved from a cache
 * keyed by the tag tuple so the request hot path allocates no new {@code Meter.Id}/builder for a seen tuple.
 */
class AbstractServerHttpHandlerMetricsTest {

  /** The budget is JVM-wide: another test of the fork that filled it would put every name under "other". */
  @BeforeEach
  void forgetTheNamesOfOtherTests() {
    AbstractServerHttpHandler.resetDatabaseBudget();
  }

  @Test
  void pathTemplateCollapsesUnmatchedUriToBoundedConstant() {
    // No PathTemplateMatch is attached: the exchange represents a Studio "/" fallback / 404-probe request
    // whose relative path is fully client-controlled.
    final HttpServerExchange exchange = new HttpServerExchange(null);
    exchange.setRelativePath("/unmatched/attacker-controlled-12345?cache-buster=987");

    // The raw URI must never leak into the tag value; it collapses to a single bounded constant.
    assertThat(AbstractServerHttpHandler.pathTemplate(exchange)).isEqualTo("unmatched");
  }

  @Test
  void pathTemplateReturnsRouteTemplateWhenMatched() {
    final HttpServerExchange exchange = new HttpServerExchange(null);
    exchange.putAttachment(PathTemplateMatch.ATTACHMENT_KEY,
        new PathTemplateMatch("/command/{database}", Map.of("database", "graph")));

    // A matched route keeps its low-cardinality template, never the concrete database name.
    assertThat(AbstractServerHttpHandler.pathTemplate(exchange)).isEqualTo("/command/{database}");
  }

  @Test
  void httpRequestTimerIsCachedPerTagTuple() {
    final Timer first = AbstractServerHttpHandler.httpRequestTimer("GET", "unmatched", "200", "none");
    final Timer second = AbstractServerHttpHandler.httpRequestTimer("GET", "unmatched", "200", "none");

    // Same tag tuple -> the exact same cached Timer instance (no new Meter.Id/builder per request).
    assertThat(second).isSameAs(first);

    // A different tuple resolves to a distinct timer.
    final Timer differentStatus = AbstractServerHttpHandler.httpRequestTimer("GET", "unmatched", "500", "none");
    assertThat(differentStatus).isNotSameAs(first);
  }

  @Test
  void httpRequestTimerSharesOneSeriesAcrossMethodsOutsideTheStandardSet() {
    // Every method outside the standard set lands on the same series, and on the same cache entry, so the number
    // of timers does not depend on how many distinct method tokens were seen.
    AbstractServerHttpHandler.invalidateTimerCache();
    try {
      final Timer first = AbstractServerHttpHandler.httpRequestTimer("XMETHOD0", "unmatched", "200", "none");
      for (int i = 1; i < 1_000; i++)
        assertThat(AbstractServerHttpHandler.httpRequestTimer("XMETHOD" + i, "unmatched", "200", "none")).isSameAs(first);

      assertThat(AbstractServerHttpHandler.httpRequestTimerCacheSize()).isEqualTo(1);
      assertThat(first.getId().getTag("method")).isEqualTo("OTHER");

      final long inventedMethodMeters = Metrics.globalRegistry.find("arcadedb.http.requests").timers().stream()
          .map(t -> t.getId().getTag("method"))
          .filter(m -> m != null && m.startsWith("XMETHOD"))
          .count();
      assertThat(inventedMethodMeters).as("a method outside the standard set must never become a tag value").isZero();
    } finally {
      AbstractServerHttpHandler.invalidateTimerCache();
    }
  }

  @Test
  void httpRequestTimerKeepsASeriesPerStandardMethod() {
    AbstractServerHttpHandler.invalidateTimerCache();
    try {
      final Timer get = AbstractServerHttpHandler.httpRequestTimer("GET", "unmatched", "200", "none");
      final Timer post = AbstractServerHttpHandler.httpRequestTimer("POST", "unmatched", "200", "none");
      final Timer other = AbstractServerHttpHandler.httpRequestTimer("XMETHOD0", "unmatched", "200", "none");

      assertThat(post).isNotSameAs(get);
      assertThat(other).isNotSameAs(get).isNotSameAs(post);
      assertThat(get.getId().getTag("method")).isEqualTo("GET");
      assertThat(post.getId().getTag("method")).isEqualTo("POST");
      assertThat(AbstractServerHttpHandler.httpRequestTimerCacheSize()).isEqualTo(3);
    } finally {
      AbstractServerHttpHandler.invalidateTimerCache();
    }
  }

  /**
   * Issue #15083: the timers of a dropped database leave the cache and the registries; the values of the tag that name no
   * database ("none", "unknown", "other") are not a dropped database, and nobody else's timers are touched.
   */
  @Test
  void aDroppedDatabaseTakesItsHttpTimersWithIt() {
    AbstractServerHttpHandler.invalidateTimerCache();
    try {
      AbstractServerHttpHandler.httpRequestTimer("POST", "/drop15083/{database}", "200", "dropped15083");
      AbstractServerHttpHandler.httpRequestTimer("POST", "/drop15083/{database}", "500", "dropped15083");
      final Timer kept = AbstractServerHttpHandler.httpRequestTimer("POST", "/drop15083/{database}", "200", "kept15083");
      final String[] reservedValues = { "none", "unknown", "other" };
      final Timer[] reserved = new Timer[reservedValues.length];
      for (int i = 0; i < reservedValues.length; i++)
        reserved[i] = AbstractServerHttpHandler.httpRequestTimer("POST", "/drop15083/{database}", "200", reservedValues[i]);
      assertThat(httpTimersOf("dropped15083")).hasSize(2);

      DroppedDatabaseMetrics.remove("dropped15083");
      for (final String value : reservedValues)
        DroppedDatabaseMetrics.remove(value);

      assertThat(httpTimersOf("dropped15083")).as("the series of the dropped database are out of the registry").isEmpty();
      assertThat(AbstractServerHttpHandler.httpRequestTimerCacheSize()).as("and out of the cache").isEqualTo(4);
      assertThat(httpTimersOf("kept15083")).containsExactly(kept);
      for (int i = 0; i < reservedValues.length; i++)
        assertThat(httpTimersOf(reservedValues[i])).as("db=%s", reservedValues[i]).containsExactly(reserved[i]);
    } finally {
      AbstractServerHttpHandler.invalidateTimerCache();
      new ArrayList<>(Metrics.globalRegistry.find("arcadedb.http.requests").tag("path", "/drop15083/{database}").meters())
          .forEach(Metrics.globalRegistry::remove);
    }
  }

  /**
   * Issue #15083: a request is tagged with its database right before its timer is resolved, so one that was tagged a moment
   * before the drop resolves the timer a moment after. It registered a series under the dropped name again, which nothing
   * removed until the name was dropped once more. It is counted as a request tagged after the drop is: under "unknown".
   */
  @Test
  void aRequestTimedAfterTheDropDoesNotRegisterTheSeriesAgain() {
    AbstractServerHttpHandler.invalidateTimerCache();
    try {
      AbstractServerHttpHandler.httpRequestTimer("POST", "/drop15083/{database}", "200", "lateHttp15083");
      DroppedDatabaseMetrics.remove("lateHttp15083");

      final Timer late = AbstractServerHttpHandler.httpRequestTimer("POST", "/drop15083/{database}", "200", "lateHttp15083");

      assertThat(late.getId().getTag("db")).as("the late request is counted, as one of no known database").isEqualTo("unknown");
      assertThat(httpTimersOf("lateHttp15083")).isEmpty();
      assertThat(AbstractServerHttpHandler.httpRequestTimerCacheSize()).isEqualTo(1);
    } finally {
      AbstractServerHttpHandler.invalidateTimerCache();
      new ArrayList<>(Metrics.globalRegistry.find("arcadedb.http.requests").tag("path", "/drop15083/{database}").meters())
          .forEach(Metrics.globalRegistry::remove);
    }
  }

  private static Collection<Timer> httpTimersOf(final String database) {
    return Metrics.globalRegistry.find("arcadedb.http.requests").tag("path", "/drop15083/{database}").tag("db", database).timers();
  }

  /**
   * The registry filter DENIES a meter whose db would be one name too many, and a denied meter records nothing: the handler has to
   * collapse the names past the budget onto "other" before it gets there, or every request on the 1,002nd database and on every one
   * after it is left out of the series, the "other" one included (issue #15077).
   * <p>
   * The series the handler chose are replayed on a registry of this test's own carrying the same filter the server installs, rather
   * than read back from {@code Metrics.globalRegistry}, which carries the filter only once a server has started in this fork: what
   * it denies would depend on the test order. All the names but the last ones are admitted without asking the handler for their
   * timer, which spares the global registry a thousand histograms.
   */
  @Test
  void requestsOnDatabasesPastTheBudgetAreRecordedOnTheOverflowSeriesNotDropped() {
    final String path = "/db-budget-test/{database}";
    final MeterRegistry registry = new SimpleMeterRegistry();
    registry.config().meterFilter(AbstractServerHttpHandler.databaseTagFilter());
    AbstractServerHttpHandler.resetDatabaseBudget();
    AbstractServerHttpHandler.invalidateTimerCache();
    try {
      final int extra = 50;
      final int databases = AbstractServerHttpHandler.MAX_DB_TAG_VALUES + extra;
      for (int i = 0; i < databases; i++) {
        final String name = "db" + i;
        final String tag;
        if (i > 0 && i < AbstractServerHttpHandler.MAX_DB_TAG_VALUES - 1) {
          assertThat(AbstractServerHttpHandler.DATABASE_BUDGET.admit(name)).isTrue();
          tag = name;
        } else {
          tag = AbstractServerHttpHandler.httpRequestTimer("GET", path, "200", name).getId().getTag("db");
          assertThat(tag).isEqualTo(i < AbstractServerHttpHandler.MAX_DB_TAG_VALUES ? name : "other");
        }
        Timer.builder("arcadedb.http.requests").tag("path", path).tag("db", tag).register(registry).record(1_000L, TimeUnit.NANOSECONDS);
      }

      long recorded = 0;
      for (final Timer timer : registry.find("arcadedb.http.requests").tag("path", path).timers())
        recorded += timer.count();
      assertThat(recorded).as("every request is counted on some series").isEqualTo(databases);

      final Timer overflow = registry.find("arcadedb.http.requests").tag("path", path).tag("db", "other").timer();
      assertThat(overflow).as("the names past the budget share the overflow series").isNotNull();
      assertThat(overflow.count()).isEqualTo(extra);
      assertThat(registry.find("arcadedb.http.requests").tag("path", path).tag("db", "db0").timer()).isNotNull();

      // The constants for a route with no database cost no budget: they are still tagged as they are once the budget is full
      assertThat(AbstractServerHttpHandler.httpRequestTimer("GET", path, "200", "none").getId().getTag("db")).isEqualTo("none");
      assertThat(AbstractServerHttpHandler.httpRequestTimer("GET", path, "200", "unknown").getId().getTag("db")).isEqualTo("unknown");
    } finally {
      AbstractServerHttpHandler.invalidateTimerCache();
      AbstractServerHttpHandler.resetDatabaseBudget();
      for (final Meter meter : new ArrayList<>(Metrics.globalRegistry.find("arcadedb.http.requests").tag("path", path).meters()))
        Metrics.globalRegistry.remove(meter);
    }
  }

  /**
   * The budget bounds the databases that have series, not the ones the server ever had: after a thousand create/drop cycles every
   * new database was tagged "other" until the JVM restarted, with a handful of databases left (issue #15077).
   */
  @Test
  void aDroppedDatabaseGivesItsPlaceInTheBudgetToTheNextOne() {
    final String path = "/db-budget-release-test/{database}";
    AbstractServerHttpHandler.invalidateTimerCache();
    try {
      for (int i = 0; i < AbstractServerHttpHandler.MAX_DB_TAG_VALUES; i++)
        assertThat(AbstractServerHttpHandler.DATABASE_BUDGET.admit("db" + i)).isTrue();
      assertThat(AbstractServerHttpHandler.httpRequestTimer("GET", path, "200", "created-later").getId().getTag("db")).isEqualTo("other");

      DroppedDatabaseMetrics.remove("db5");

      assertThat(AbstractServerHttpHandler.httpRequestTimer("GET", path, "200", "created-later").getId().getTag("db"))
          .isEqualTo("created-later");
      // One slot was freed, not the whole budget
      assertThat(AbstractServerHttpHandler.httpRequestTimer("GET", path, "200", "one-too-many").getId().getTag("db")).isEqualTo("other");
    } finally {
      AbstractServerHttpHandler.invalidateTimerCache();
      MicrometerQueryMetricsRecorder.invalidateTimerCache();
      for (final Meter meter : new ArrayList<>(Metrics.globalRegistry.find("arcadedb.http.requests").tag("path", path).meters()))
        Metrics.globalRegistry.remove(meter);
    }
  }

  @Test
  void methodTagKeepsEveryStandardMethodAndCollapsesTheRest() {
    final Set<String> standard = Set.of("GET", "HEAD", "POST", "PUT", "DELETE", "PATCH", "OPTIONS", "TRACE", "CONNECT");
    for (final String method : standard)
      assertThat(AbstractServerHttpHandler.methodTag(method)).isEqualTo(method);

    // The method token is case sensitive; anything outside the standard set collapses, whatever its length.
    for (final String method : new String[] { "get", "Get", "PROPFIND", "XMETHOD1", "", "G".repeat(4_096) })
      assertThat(AbstractServerHttpHandler.methodTag(method)).isEqualTo("OTHER");

    // The registry-side bound counts every value the tag can take: the standard methods plus the collapse value.
    assertThat(AbstractServerHttpHandler.MAX_METHOD_TAG_VALUES).isEqualTo(standard.size() + 1);

    // However many distinct tokens arrive, the tag takes one value for all of them.
    final Set<String> seen = new HashSet<>();
    for (int i = 0; i < 100; i++)
      seen.add(AbstractServerHttpHandler.methodTag("XMETHOD" + i));
    assertThat(seen).containsExactly("OTHER");
  }

  @Test
  void databaseTagKeepsTheNameOfADatabaseThatExists(@TempDir final Path root) {
    final DatabaseInternal graph = (DatabaseInternal) new DatabaseFactory(root.resolve("graph").toString()).create();
    try {
      final FakeArcadeDBServer server = FakeArcadeDBServer.create().database("graph", new ServerDatabase(null, graph));

      final HttpServerExchange exchange = new HttpServerExchange(null);
      exchange.putAttachment(PathTemplateMatch.ATTACHMENT_KEY,
          new PathTemplateMatch("/query/{database}", Map.of("database", "graph")));

      assertThat(AbstractServerHttpHandler.databaseTag(exchange, server)).isEqualTo("graph");
    } finally {
      graph.drop();
    }
  }

  @Test
  void databaseTagCollapsesAnUnknownDatabaseToBoundedConstant() {
    // Issue #6805: {database} matches any path segment and the RED timer is recorded in a finally block that
    // also runs for the 401 an unauthenticated caller gets, so echoing the raw parameter registered one
    // permanent percentile-histogram Timer per invented name - the #5025 leak on the other half of the tuple.
    final FakeArcadeDBServer server = FakeArcadeDBServer.create();

    final HttpServerExchange exchange = new HttpServerExchange(null);
    exchange.putAttachment(PathTemplateMatch.ATTACHMENT_KEY,
        new PathTemplateMatch("/query/{database}", Map.of("database", "db12345")));

    assertThat(AbstractServerHttpHandler.databaseTag(exchange, server)).isEqualTo("unknown");
  }

  @Test
  void databaseTagIsNoneForRoutesThatAreNotDatabaseScoped() {
    final FakeArcadeDBServer server = FakeArcadeDBServer.create();

    final HttpServerExchange withoutParameter = new HttpServerExchange(null);
    withoutParameter.putAttachment(PathTemplateMatch.ATTACHMENT_KEY, new PathTemplateMatch("/ready", Map.of()));
    assertThat(AbstractServerHttpHandler.databaseTag(withoutParameter, server)).isEqualTo("none");

    // No route matched at all (Studio "/" fallback, 404 probe).
    assertThat(AbstractServerHttpHandler.databaseTag(new HttpServerExchange(null), server)).isEqualTo("none");
  }
}
