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
package com.arcadedb.server;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** The names of {@code list databases} (and {@code GET /api/v1/databases}) come sorted, not in the order of a hash table. */
class DatabaseListingOrderIT extends BaseGraphServerTest {
  @Test
  void availableDatabaseNamesAreSorted() {
    final ServerControlPlane controlPlane = new ServerControlPlane(getServer(0));
    final String[] names = { "zeta", "alpha", "Mid", "beta", "omega", "gamma", "delta", "kappa", "sigma", "theta" };
    try {
      for (final String name : names)
        controlPlane.createDatabase(name);

      final List<String> listed = new ArrayList<>(getServer(0).getAvailableDatabaseNames());
      assertThat(listed).contains(names).isSorted();
    } finally {
      for (final String name : names)
        controlPlane.dropDatabase(name);
    }
  }
}
