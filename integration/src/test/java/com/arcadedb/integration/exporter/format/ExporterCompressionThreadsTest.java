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
package com.arcadedb.integration.exporter.format;

import com.arcadedb.integration.exporter.ExporterContext;
import com.arcadedb.integration.exporter.ExporterSettings;
import com.arcadedb.integration.importer.ConsoleLogger;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The export uses no more compression threads than the available processors.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ExporterCompressionThreadsTest {
  @Test
  void configuredCountIsBoundedByTheAvailableProcessors() {
    final ExporterSettings settings = new ExporterSettings();
    settings.compressionThreads = ExporterSettings.MAX_COMPRESSION_THREADS;

    final JsonlExporterFormat format = new JsonlExporterFormat(null, settings, new ExporterContext(), new ConsoleLogger(0));

    assertThat(format.resolveCompressionThreads()).isEqualTo(
        Math.min(ExporterSettings.MAX_COMPRESSION_THREADS, Runtime.getRuntime().availableProcessors()));

    settings.compressionThreads = 0;
    assertThat(format.resolveCompressionThreads()).isZero();
  }
}
