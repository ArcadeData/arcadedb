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
package com.arcadedb.engine.timeseries;

/**
 * How far one aggregation may go.
 *
 * @param bucketCeiling the number of buckets past which the scan stops early, not positive for no ceiling
 * @param bounds        what the heap of the buckets and the time of the scan are held to, may be {@code null} (see
 *                      {@link TimeSeriesReadBounds})
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public record AggregationLimits(int bucketCeiling, TimeSeriesReadBounds bounds) {
}
