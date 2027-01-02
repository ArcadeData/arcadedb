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
package com.arcadedb.function.coll;

/**
 * apoc.coll.avg(list), as APOC answers it (issue #14101): a null element is refused. ArcadeDB's own {@code coll.avg} averages over the
 * elements that are not null and keeps doing so.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class ApocCollAvg extends CollAvg {
  @Override
  public String getName() {
    return "apoc." + super.getName();
  }

  @Override
  protected Number numberOf(final Object item) {
    return requireNumber(item);
  }
}
