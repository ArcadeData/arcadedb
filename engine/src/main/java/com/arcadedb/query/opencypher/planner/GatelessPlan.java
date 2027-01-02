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
package com.arcadedb.query.opencypher.planner;

/**
 * Where an openCypher plan is built without the optimizer gate, so its MATCH clauses always run on the legacy path (#15724). The
 * convergence of the two paths (#15593) moves these to the optimizer too: a subquery body of a statement that only reads is planned
 * with the gate of its MATCH clauses, so what is left here of the bodies is those of a statement that writes, and those a parallel
 * worker plans for each row.
 */
public enum GatelessPlan {
  /** The body of a CALL { } subquery a parallel worker runs. */
  CALL_SUBQUERY_BODY,
  /** The body of an EXISTS { }, COUNT { } or COLLECT { } subquery a parallel worker runs, planned again for each outer row. */
  EXISTS_COUNT_COLLECT_BODY,
  /** A branch of a UNION run with a seed row, inside a subquery a parallel worker runs. */
  SEEDED_UNION_BRANCH,
  /** The count push-down form of a statement. */
  FOLDED_COUNT,
  /** A part of a count over disconnected patterns, unless a filter of a relationship in it reads another name of the pattern. */
  DISCONNECTED_COUNT_PART
}
