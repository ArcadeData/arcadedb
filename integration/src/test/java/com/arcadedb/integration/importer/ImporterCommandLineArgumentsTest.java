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
package com.arcadedb.integration.importer;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The argument loop of the importer stopped one argument short: a last option with no value ({@code -forceDatabaseCreate},
 * {@code -parsingLimitEntries}) was dropped without a word, and an option taken as the value of the one before it
 * ({@code -documents -database x}) became its value. The exporter refuses both (issue #11523).
 */
class ImporterCommandLineArgumentsTest {
  @Test
  void aLastOptionWithoutAValueIsRefused() {
    assertThatThrownBy(() -> new ImporterSettings().parseParameters(new String[] { "-documents", "x.csv", "-forceDatabaseCreate" }))
        .isInstanceOf(IllegalArgumentException.class).hasMessage("Missing value for -forceDatabaseCreate");
    assertThatThrownBy(() -> new ImporterSettings().parseParameters(new String[] { "-parsingLimitEntries" })).hasMessage(
        "Missing value for -parsingLimitEntries");
  }

  @Test
  void anOptionIsNotTheValueOfTheOneBeforeIt() {
    assertThatThrownBy(() -> new ImporterSettings().parseParameters(new String[] { "-documents", "-database", "x" })).hasMessage(
        "Missing value for -documents");
  }

  @Test
  void aValueThatMerelyStartsWithADashIsStillAValue() {
    final ImporterSettings settings = new ImporterSettings();
    settings.parseParameters(new String[] { "-documents", "-not-an-option.csv", "-forceDatabaseCreate", "true" });

    assertThat(settings.documents).isEqualTo("-not-an-option.csv");
    assertThat(settings.forceDatabaseCreate).isTrue();
  }

  @Test
  void anArgumentWithoutADashNamesItself() {
    assertThatThrownBy(() -> new ImporterSettings().parseParameters(new String[] { "documents", "x" })).hasMessage(
        "Arguments must begin with '-', found 'documents'");
  }

  @Test
  void anEmptyArgumentIsRefusedNotACrash() {
    assertThatThrownBy(() -> new ImporterSettings().parseParameters(new String[] { "" })).isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Arguments must begin with '-', found ''");
  }
}
