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
package com.arcadedb.database;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CrossDatabaseRIDEncodingTest {
  @Test
  void localRIDIsUnchanged() {
    for (final int bucket : new int[] { -1, 0, 5, 63, 64, 8_388_607 }) {
      assertThat(RID.linkOf(bucket)).isZero();
      assertThat(RID.toStoredBucketId(bucket)).isEqualTo(bucket);
      assertThat(RID.fromStoredBucketId(bucket)).isEqualTo(bucket);
    }
    assertThat(new RID(5, 7).toString()).isEqualTo("#5:7");
  }

  @Test
  void foreignRIDRoundTripsAndStaysShort() {
    for (final int link : new int[] { 1, 16, 255 })
      for (final int bucket : new int[] { 0, 5, 31, 4_000, 8_388_607 }) {
        final int bucketId = RID.linkedBucketId(link, bucket);
        assertThat(RID.linkOf(bucketId)).isEqualTo(link);
        assertThat(RID.localBucketOf(bucketId)).isEqualTo(bucket);

        final long stored = RID.toStoredBucketId(bucketId);
        assertThat(stored).isLessThan(-1L);
        assertThat(RID.fromStoredBucketId(stored)).isEqualTo(bucketId);
      }

    assertThat(Binary.getNumberSpace(RID.toStoredBucketId(RID.linkedBucketId(255, 31)))).isEqualTo(2);
    assertThat(Binary.getNumberSpace(RID.toStoredBucketId(RID.linkedBucketId(255, 4_000)))).isEqualTo(3);
  }

  @Test
  void outOfRangeIsRefused() {
    assertThatThrownBy(() -> RID.linkedBucketId(256, 1)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> RID.linkedBucketId(1, 8_388_608)).isInstanceOf(IllegalArgumentException.class);
    for (final String text : new String[] { "#256:1:1", "#-1:1:1", "#1:8388608:1", "#1:-1:1", "#4294967297:5:7", "#1:4294967301:7" })
      assertThatThrownBy(() -> new RID(text)).as(text).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void textFormHasThreeParts() {
    final RID rid = new RID(RID.linkedBucketId(2, 5), 7);
    assertThat(rid.toString()).isEqualTo("#2:5:7");
    assertThat(RID.is("#2:5:7")).isTrue();
    assertThat(new RID("#2:5:7")).isEqualTo(rid);
    assertThat(rid).isNotEqualTo(new RID(5, 7));
  }
}
