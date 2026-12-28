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

import com.arcadedb.database.async.DatabaseAsyncExecutorImpl;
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

  /**
   * The expected counts are long, and the OrientDB importer sizes its RID map with them: cast to int, 99999999999 wrapped to
   * 1215752191 and 3000000000 to a negative size. The map is sized with a bounded count instead.
   */
  @Test
  void anExpectedCountBeyondAnIntDoesNotWrapWhereItSizesTheRidMap() {
    final long expected = parse("expectedVertices", "99999999999").expectedVertices;

    assertThat(OrientDBImporter.expectedIndexEntries(expected)).isEqualTo(OrientDBImporter.MAX_EXPECTED_INDEX_ENTRIES);
    assertThat(OrientDBImporter.expectedIndexEntries(parse("expectedEdges", "3000000000").expectedEdges)).isEqualTo(
        OrientDBImporter.MAX_EXPECTED_INDEX_ENTRIES);
    // TEN BYTES FOR EACH EXPECTED VERTEX AND EACH EXPECTED EDGE, IN ONE BUFFER WHOSE SIZE IS AN int
    assertThat(OrientDBImporter.MAX_EXPECTED_INDEX_ENTRIES * 10L * 2).isLessThanOrEqualTo(Integer.MAX_VALUE);
    assertThat(OrientDBImporter.expectedIndexEntries(1_000)).isEqualTo(1_000);
    assertThat(OrientDBImporter.expectedIndexEntries(0)).isZero();
  }

  /** -1 is the CSV parser's own "no limit" for the length of a value, which the analysis and the load both hand it as written. */
  @Test
  void maxPropertySizeKeepsAcceptingTheNoLimitValue() {
    assertThat(parse("maxPropertySize", "-1").getIntValue("maxPropertySize", 0)).isEqualTo(-1);
    assertThatThrownBy(() -> parse("maxPropertySize", "-2")).hasMessageContaining("Invalid value '-2' for -maxPropertySize");
  }

  @Test
  void theVectorIndexSettingsAreCheckedToo() {
    for (final String name : new String[] { "m", "beamWidth" }) {
      assertThatThrownBy(() -> parse(name, "abc")).hasMessage("Invalid value 'abc' for -" + name + ": it must be a whole number");
      assertThatThrownBy(() -> parse(name, "-1")).hasMessageContaining("Invalid value '-1' for -" + name);
      assertThat(parse(name, " 16 ").getIntValue(name, 0)).isEqualTo(16);
    }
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

  @Test
  void parallelAboveTheMaximumIsCapped() {
    final ImporterSettings settings = parse("parallel", "2147483647");

    assertThat(settings.parallel).isEqualTo(DatabaseAsyncExecutorImpl.MAX_WORKER_THREADS);
    assertThat(settings.getIntValue("parallel", 0)).isEqualTo(DatabaseAsyncExecutorImpl.MAX_WORKER_THREADS);
  }
}
