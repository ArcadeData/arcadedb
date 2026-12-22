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
package com.arcadedb.query.opencypher.paths;

/** What the comparison of the two openCypher paths found for one query (#15724). */
public enum Verdict {
  /** The rows agree: as a multiset, and in order when the query has ORDER BY. */
  AGREE,
  /** SKIP or LIMIT without ORDER BY: each path may pick other rows, so only the counts were compared, and they agree. */
  COUNT_ONLY,
  /** ORDER BY: the same rows, in another sequence. Ties may explain it; a pin test picks data without ties. */
  ORDER_ONLY,
  /** The rows differ. */
  MISMATCH,
  /** Both paths threw the same kind of exception: they refuse the query alike. */
  BOTH_FAILED,
  /** The optimizer path threw, the legacy path answered. */
  OPTIMIZER_FAILED,
  /** The legacy path threw, the optimizer path answered. */
  LEGACY_FAILED,
  /** The optimizer path ran past the budget of the comparison. */
  OPTIMIZER_TIMEOUT,
  /** The legacy path ran past the budget of the comparison: it can be far slower than the optimizer on purpose (#15432). */
  LEGACY_TIMEOUT,
  /** The optimizer has no plan for the query, so there is no second path to compare with. */
  NOT_OPTIMIZED
}
