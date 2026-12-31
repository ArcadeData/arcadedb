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
package com.arcadedb.utility;

import com.arcadedb.GlobalConfiguration;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class UrlRedactionTest {

  @Test
  void userInformationQueryAndFragmentAreMasked() {
    assertThat(UrlRedaction.redact("https://jay:hunter2@store.example:8443/a/b.zip?sig=abc&x=1"))
        .isEqualTo("https://*****@store.example:8443/a/b.zip?*****");
    assertThat(UrlRedaction.redact("https://store.example/a#token=abc")).isEqualTo("https://store.example/a#*****");
    assertThat(UrlRedaction.redact("http://token@store.example")).isEqualTo("http://*****@store.example");
  }

  @Test
  void textWithNothingToMaskIsReturnedAsItIs() {
    final String plain = "file:///tmp/backup.zip";
    assertThat(UrlRedaction.redact(plain)).isEqualTo(plain);
    assertThat(UrlRedaction.redact("/tmp/a?b")).isEqualTo("/tmp/a?b");
    assertThat(UrlRedaction.redact("https://store.example/a/b@v1.csv")).isEqualTo("https://store.example/a/b@v1.csv");
    assertThat(UrlRedaction.redact(null)).isNull();
  }

  @Test
  void aUrlOnItsOwnIsNotReadAsStartupCommands() {
    assertThat(UrlRedaction.redact("https://h/x?token=abc,restore:def")).isEqualTo("https://h/x?*****");
    assertThat(UrlRedaction.redact("https://u:a,import:b@h/x")).isEqualTo("https://*****@h/x");
  }

  @Test
  void theTextAroundAUrlIsKept() {
    assertThat(UrlRedaction.redact("Cannot read 'https://h/x?k=a'b' now")).isEqualTo("Cannot read 'https://h/x?*****'b' now");
    assertThat(UrlRedaction.redact("fetching: http://h/x?k=a'b,c")).isEqualTo("fetching: http://h/x?*****");
    assertThat(UrlRedaction.redactStartupCommands("import:http://h/x?k=a,b,restore:http://u:p@h/y?k=c}"))
        .isEqualTo("import:http://h/x?*****,restore:http://*****@h/y?*****}");
  }

  @Test
  void defaultDatabasesReportMasksTheUrlsOfItsCommands() {
    assertThat(GlobalConfiguration.SERVER_DEFAULT_DATABASES.publishableValue(
        "a[jay:hunter2:admin]{import:https://u:p@h/seed.csv?sig=k1;part=k2};b[ann:secret12]{restore:http://h/b.zip?t=k3}"))
        .isEqualTo(
            "a[jay:*****:admin]{import:https://*****@h/seed.csv?*****};b[ann:*****]{restore:http://h/b.zip?*****}");
    // the characters the entries and their fields are split on, inside the user information of a URL
    assertThat(GlobalConfiguration.SERVER_DEFAULT_DATABASES.publishableValue("a[jay:hunter2]{import:https://u:pa;x:word@h/x}"))
        .isEqualTo("a[jay:*****]{import:https://*****@h/x}");
    // a credential block is read by its own fields only
    assertThat(GlobalConfiguration.SERVER_DEFAULT_DATABASES.publishableValue("a[http://u:p@h:secretTail]"))
        .isEqualTo("a[http:*****]");
  }

  @Test
  void aPasswordCutByAPathSeparatorIsMaskedWhole() {
    assertThat(UrlRedaction.redact("http://jay:hun/ter2@store.example/x?sig=k")).isEqualTo("http://*****@store.example/x?*****");
    assertThat(UrlRedaction.redact("http://jay:hun?ter2@store.example/x")).isEqualTo("http://*****@store.example/x");
    assertThat(UrlRedaction.redact("http://store.example:8080/a@b")).isEqualTo("http://store.example:8080/a@b");
    assertThat(UrlRedaction.redact("http://[::1]/a@b")).isEqualTo("http://[::1]/a@b");
  }
}
