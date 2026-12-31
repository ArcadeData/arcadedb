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
package com.arcadedb.server.http;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * How {@link RequestOriginPolicy} compares an origin with the {@code Host} header and with a list.
 */
class RequestOriginPolicyTest {

  @ParameterizedTest
  @CsvSource({ //
      "http://db.example.com:2480, db.example.com:2480", //
      "http://DB.example.com:2480, db.EXAMPLE.com:2480", //
      "http://db.example.com, db.example.com", //
      "http://db.example.com, db.example.com:80", //
      "https://db.example.com, db.example.com", //
      "https://db.example.com, db.example.com:443", //
      "https://db.example.com:443, db.example.com", //
      "https://db.example.com:8443, db.example.com:8443", //
      "http://my_host:2480, my_host:2480", //
      "http://[::1]:2480, [::1]:2480", //
      "http://[2001:DB8::1], [2001:db8::1]:80" })
  void theSameHostAndPort(final String origin, final String host) {
    assertThat(RequestOriginPolicy.isSameHost(origin, host)).isTrue();
  }

  @ParameterizedTest
  @CsvSource(value = { //
      "http://other.example.com:2480, db.example.com:2480", //
      "http://db.example.com:3000, db.example.com:2480", //
      "http://db.example.com, db.example.com:2480", //
      "http://db.example.com, db.example.com:443", //
      "http://db.example.com.other.example, db.example.com", //
      "http://[::1]:2480, [::2]:2480", //
      "null, null", //
      "null, db.example.com", //
      "http://, ''", //
      "db.example.com, db.example.com", //
      "app://db.example.com, db.example.com", //
      "http://db.example.com, NONE" }, nullValues = "NONE")
  void anotherHostOrPort(final String origin, final String host) {
    assertThat(RequestOriginPolicy.isSameHost(origin, host)).isFalse();
  }

  @Test
  void aListNamesItsOriginsIgnoringTheCase() {
    final List<String> allowed = List.of("https://app.example.com");
    assertThat(RequestOriginPolicy.isListed(allowed, "https://APP.example.com")).isTrue();
    assertThat(RequestOriginPolicy.isListed(allowed, "http://app.example.com")).isFalse();
    assertThat(RequestOriginPolicy.isListed(allowed, null)).isFalse();
    assertThat(RequestOriginPolicy.isListed(List.of("*"), "https://any.example.com")).isTrue();
    assertThat(RequestOriginPolicy.isListed(List.of("*"), null)).isTrue();
    assertThat(RequestOriginPolicy.isListed(List.of(), "https://app.example.com")).isFalse();
  }

  @Test
  void theSettingIsReadAsABrowserWritesAnOrigin() {
    assertThat(RequestOriginPolicy.parse(
        " https://a.example.com:443 , HTTP://b.example.com:80/,https://c.example.com:80, http://d.example.com:8443,null,,*")).containsExactly(
        "https://a.example.com", "HTTP://b.example.com", "https://c.example.com:80", "http://d.example.com:8443", "*");
    assertThat(RequestOriginPolicy.parse(null)).isEmpty();
  }
}
