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
 * A numeric importer setting with a value that is not a number failed (when it failed) with an unnamed {@code For input string:
 * "abc"}, {@code analysisLimitBytes = abc} with {@code For input string: "A"}, a negative {@code maxProperties} with a
 * NegativeArraySizeException and a negative skip count or limit was accepted and read the header as data. The refusal now names the
 * setting and the value.
 */
class ImporterNumericSettingValuesTest {
  private static ImporterSettings parse(final String name, final String value) {
    final ImporterSettings settings = new ImporterSettings();
    settings.parseParameter(name, value);
    return settings;
  }

  @Test
  void aValueThatIsNotANumberNamesTheSetting() {
    for (final String name : new String[] { "commitEvery", "parsingLimitEntries", "analysisLimitEntries", "documentsSkipEntries",
        "verticesSkipEntries", "edgesSkipEntries", "expectedVertices", "expectedEdges", "maxProperties", "maxPropertySize",
        "maxValueSampling", "objectNestLevel", "parallel", "analyzingLimitEntries" })
      assertThatThrownBy(() -> parse(name, "abc")).isInstanceOf(IllegalArgumentException.class)
          .hasMessage("Invalid value 'abc' for -" + name + ": it must be a whole number");

    assertThatThrownBy(() -> parse("analysisLimitBytes", "abc")).hasMessageContaining("Invalid value 'abc' for -analysisLimitBytes");
    assertThatThrownBy(() -> parse("parsingLimitBytes", "abc")).hasMessageContaining("Invalid value 'abc' for -parsingLimitBytes");
  }

  @Test
  void aNegativeCountIsRefused() {
    for (final String name : new String[] { "documentsSkipEntries", "parsingLimitEntries", "analysisLimitEntries", "maxProperties",
        "expectedVertices", "analyzingLimitEntries" })
      assertThatThrownBy(() -> parse(name, "-1")).hasMessageContaining("Invalid value '-1' for -" + name);
  }

  @Test
  void aValueBeyondAnIntIsAcceptedWhereTheFieldIsALong() {
    assertThat(parse("expectedVertices", "99999999999").expectedVertices).isEqualTo(99999999999L);
    assertThatThrownBy(() -> parse("commitEvery", "99999999999")).hasMessageContaining("Invalid value '99999999999' for -commitEvery");
  }

  @Test
  void validValuesAreStillTaken() {
    final ImporterSettings settings = parse("commitEvery", "100");
    settings.parseParameter("analysisLimitBytes", "64KB");
    settings.parseParameter("documentsSkipEntries", "2");
    settings.parseParameter("maxProperties", "10");

    assertThat(settings.commitEvery).isEqualTo(100);
    assertThat(settings.analysisLimitBytes).isEqualTo(64 * 1024L);
    assertThat(settings.documentsSkipEntries).isEqualTo(2L);
  }

  @Test
  void aNegativeSizeIsRefusedWhateverItsFraction() {
    for (final String name : new String[] { "analysisLimitBytes", "parsingLimitBytes" })
      for (final String value : new String[] { "-0.5B", "-1", "-0.5KB" })
        assertThatThrownBy(() -> parse(name, value)).hasMessageContaining("Invalid value '" + value + "' for -" + name);

    assertThat(parse("parsingLimitBytes", "0").parsingLimitBytes).isZero();
  }

  @Test
  void theValueReadLaterIsTheNumberThatWasChecked() {
    final ImporterSettings settings = parse("maxProperties", " 10 ");
    settings.parseParameter("analyzingLimitEntries", " 7 ");

    assertThat(settings.getIntValue("maxProperties", 0)).isEqualTo(10);
    assertThat(settings.getLongValue("analyzingLimitEntries", 0)).isEqualTo(7L);
  }

  @Test
  void parallelIsAtLeastOne() {
    assertThatThrownBy(() -> parse("parallel", "0")).hasMessageContaining("Invalid value '0' for -parallel");
    assertThat(parse("parallel", "4").parallel).isEqualTo(4);
  }
}
