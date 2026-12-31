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
package com.arcadedb.engine;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The read buffer of a snapshot stream is sized by the bytes and by the number of pages of the file it reads.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class PageSnapshotReadRunTest {
  @Test
  void usualPageSizesReadSixteenPagesPerRun() {
    assertThat(PageSnapshot.readRunPages(64 * 1024, 100)).isEqualTo(16);
    assertThat(PageSnapshot.readRunPages(256 * 1024, 100)).isEqualTo(16);
  }

  @Test
  void largePagesReadFewerPagesPerRun() {
    assertThat(PageSnapshot.readRunPages(1024 * 1024, 100)).isEqualTo(4);
    assertThat(PageSnapshot.readRunPages(8 * 1024 * 1024, 100)).isEqualTo(1);
    assertThat(PageSnapshot.readRunPages(Integer.MAX_VALUE, 1)).isEqualTo(1);
  }

  @Test
  void aRunIsNeverLongerThanTheFile() {
    assertThat(PageSnapshot.readRunPages(64 * 1024, 3)).isEqualTo(3);
    assertThat(PageSnapshot.readRunPages(Integer.MAX_VALUE, 0)).isZero();
    assertThat(PageSnapshot.readRunPages(64 * 1024, 0)).isZero();
  }
}
