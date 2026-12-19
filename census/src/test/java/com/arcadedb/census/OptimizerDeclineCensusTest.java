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
package com.arcadedb.census;

import org.junit.jupiter.api.Test;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;
import org.objectweb.asm.tree.AbstractInsnNode;
import org.objectweb.asm.tree.ClassNode;
import org.objectweb.asm.tree.MethodNode;

import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Every way the openCypher optimizer answers "no plan" names its reason (#15724): a method of {@code CypherOptimizer} that returns a
 * {@code PhysicalPlan} returns a literal null only through {@code decline(OptimizerDecline)}. A bare {@code return null} would send a
 * statement to the legacy MATCH path with no reason the route census can count, and the convergence of the two paths (#15593) is
 * ordered by that census.
 */
class OptimizerDeclineCensusTest {
  private static final String OPTIMIZER     = "com/arcadedb/query/opencypher/optimizer/CypherOptimizer.class";
  private static final String PHYSICAL_PLAN = "Lcom/arcadedb/query/opencypher/optimizer/plan/PhysicalPlan;";
  /** The one method allowed to return a literal null: it records the reason first. */
  private static final String DECLINE       = "decline";

  @Test
  void everyNullPlanNamesItsReason() throws Exception {
    final byte[] bytes = CompiledClasses.ofEveryModule().get(OPTIMIZER);
    assertThat(bytes).as("the scan still reaches the compiled CypherOptimizer").isNotNull();

    final ClassNode node = new ClassNode();
    new ClassReader(bytes).accept(node, 0);

    final Set<String> scanned = new TreeSet<>();
    final Set<String> offenders = new TreeSet<>();
    for (final MethodNode method : node.methods) {
      if (!Type.getReturnType(method.desc).getDescriptor().equals(PHYSICAL_PLAN))
        continue;
      scanned.add(method.name);
      if (method.name.equals(DECLINE))
        continue;
      for (AbstractInsnNode insn = method.instructions.getFirst(); insn != null; insn = insn.getNext())
        if (insn.getOpcode() == Opcodes.ACONST_NULL && nextReal(insn) != null && nextReal(insn).getOpcode() == Opcodes.ARETURN)
          offenders.add(method.name);
    }

    assertThat(scanned).as("the scan still reaches CypherOptimizer#buildPhysicalPlan, where most declines are")
        .contains("buildPhysicalPlan", "optimize", DECLINE);
    assertThat(offenders).as("methods of CypherOptimizer returning a null PhysicalPlan without decline(OptimizerDecline)").isEmpty();
  }

  private static AbstractInsnNode nextReal(final AbstractInsnNode insn) {
    AbstractInsnNode next = insn.getNext();
    while (next != null && next.getOpcode() < 0)
      next = next.getNext();
    return next;
  }
}
