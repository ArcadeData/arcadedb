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
package com.arcadedb.metrics.prometheus;

import com.arcadedb.server.FakeArcadeDBServer;
import com.arcadedb.server.TestServerHelper;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The lines of a scrape a user with no database of its own gets.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class PrometheusScrapeScopeTest {

  @Test
  void onlyTheLinesNamingNoDatabaseAreKept() {
    final String kept = """
        # HELP arcadedb_http_requests_seconds HTTP request duration
        jvm_threads_live_threads 12.0
        jvm_memory_used_bytes{area="heap",id="G1 Eden Space"} 1.0
        arcadedb_http_requests_seconds_count{db="none",path="/ready"} 1
        arcadedb_http_requests_seconds_count{db="other",path="/query/{database}"} 1
        arcadedb_columnar_cache_used_bytes{database="*",} 0.0
        """;
    final String left = """
        arcadedb_http_requests_seconds_count{db="unknown",path="/query/{database}"} 1
        arcadedb_query_duration_seconds_count{db="shop",type="command"} 6
        arcadedb_columnar_dictionary_size{database="a\\b\"c}d",property="p",type="T"} 3.0
        arcadedb_timeseries_read_rows_total{db="shop",type="(expression)"} 3.0
        arcadedb_broken{db="shop
        """;

    final PrometheusScrapeScope scope = new PrometheusScrapeScope(FakeArcadeDBServer.create(),
        TestServerHelper.securityUser("reader"));

    assertThat(scope.apply(kept + left)).isEqualTo(kept);
  }
}
