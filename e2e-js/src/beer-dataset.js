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
// The OpenBeer database the test containers import when they start.
const IN_CONTAINER = "/tmp/OpenBeer.gz";

// The copy CI downloads once for all the e2e suites. Without it, the server downloads the file while it starts
const localCopy = process.env.ARCADEDB_E2E_DATASET?.trim() ? process.env.ARCADEDB_E2E_DATASET : null;

const BEER_DATASET_URL = localCopy
  ? `file://${IN_CONTAINER}`
  : "https://github.com/ArcadeData/arcadedb-datasets/raw/main/orientdb/OpenBeer.gz";

// For withCopyFilesToContainer(): makes the file BEER_DATASET_URL names available in the container
const BEER_DATASET_FILES = localCopy ? [{ source: localCopy, target: IN_CONTAINER, mode: 0o644 }] : [];

module.exports = { BEER_DATASET_URL, BEER_DATASET_FILES };
