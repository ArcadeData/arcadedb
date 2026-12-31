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
package com.arcadedb.function.vector;

import com.arcadedb.function.StatelessFunction;
import com.arcadedb.index.vector.VectorUtils;
import com.arcadedb.query.sql.executor.CommandContext;

/**
 * vector.norm(vector) - returns the L2 norm (magnitude) of a vector.
 * Delegates to {@link VectorUtils#magnitudeAsDouble(float[])} for computation.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class VectorNormFunction implements StatelessFunction {
  @Override
  public String getName() {
    return "vector.norm";
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 1;
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    if (args[0] == null)
      return null;

    // The norm answers a double, so it is not taken from the float magnitude (issue #13608): narrowed to a float, a norm beyond
    // Float.MAX_VALUE was Infinity, and every other norm was rounded to float precision before it was widened back
    final float[] v = VectorUtils.toFloatArrayOfCoordinates(args[0]);
    return VectorUtils.magnitudeAsDouble(v);
  }
}
