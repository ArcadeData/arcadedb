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
package com.arcadedb.function.sql.geo;

import org.locationtech.spatial4j.context.SpatialContext;
import org.locationtech.spatial4j.context.SpatialContextFactory;
import org.locationtech.spatial4j.io.WKTReader;
import org.locationtech.spatial4j.shape.Shape;

import java.text.ParseException;

/**
 * Spatial4j's WKT reader with the {@link GeometryComplexity} check applied to the shape inside a {@code BUFFER(shape, d)}
 * before the buffer is built, which already works on every point where its segments meet.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class BoundedWKTReader extends WKTReader {
  BoundedWKTReader(final SpatialContext ctx, final SpatialContextFactory factory) {
    super(ctx, factory);
  }

  @Override
  protected Shape parseBufferShape(final State state) throws ParseException {
    state.nextExpect('(');
    final Shape shape = shape(state);
    state.nextExpect(',');
    final double distance = shapeFactory.normDist(state.nextDouble());
    state.nextExpect(')');
    GeometryComplexity.check(shape);
    return shape.getBuffered(distance, ctx);
  }
}
