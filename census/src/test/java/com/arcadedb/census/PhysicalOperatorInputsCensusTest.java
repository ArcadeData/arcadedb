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
import org.objectweb.asm.tree.AbstractInsnNode;
import org.objectweb.asm.tree.ClassNode;
import org.objectweb.asm.tree.FieldInsnNode;
import org.objectweb.asm.tree.FieldNode;
import org.objectweb.asm.tree.MethodNode;

import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An operator of the openCypher optimizer that holds other operators names them in {@code PhysicalOperator.getInputs()} (#15799). The
 * optimizer goes through it to mark the index reads of a statement that writes the index: a seek it does not reach keeps streaming
 * while the statement moves the entries, and rows and writes are lost with no error.
 * <p>
 * The census ranges over every implementation of {@code PhysicalOperator} in the compiled modules, and over every field of one whose
 * type, array element or type argument is such an implementation: {@code getInputs()} of the class that declares the field reads it, or
 * the field is reviewed here.
 * <p>
 * It does not see an operator held through a helper type that is none, such as a record with a seek in it, nor a {@code getInputs()}
 * that reads the field and does not return it.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class PhysicalOperatorInputsCensusTest {
  private static final String              OPERATORS  = "com/arcadedb/query/opencypher/executor/operators/";
  private static final String              AUTHORITY  = OPERATORS + "PhysicalOperator";
  private static final Pattern             CLASS_NAME = Pattern.compile("L([^;<]+)");
  private static final Map<String, String> REVIEWED   = Map.of(
      "AbstractPhysicalOperator.child", "getInputs() reads it through getChild()",
      "SeekOrWalkExpand.walk", "a hop with no child, handed one input row at a time: it reads edge lists, no index",
      "SeekOrWalkExpand.seek", "a hop with no child, handed one input row at a time: it reads edge lists, no index",
      "GAVFusedChainOperator.unfusedHops", "the hops it replaces: they read a view, no index",
      "NodeIndexRangeScan.alternatives", "never executed, they name a range: the scan reads the chosen one itself, and is marked for a "
          + "write to the key of any of them (getPropertiesOfEveryIndex)",
      "NodeIndexRangeScan.equality", "never executed, it names keys: the scan reads their entries itself, and is marked as for its "
          + "alternatives (getPropertiesOfEveryIndex)",
      "NodeIndexSeek.rangeAlternatives", "the planner marks each one by the key of its own index next to the seek "
          + "(CypherOptimizer.readRangesFirstWhereWritten)");

  @Test
  void everyOperatorNamesTheOperatorsItHolds() throws Exception {
    final Map<String, byte[]> classes = CompiledClasses.ofEveryModule();
    final Set<String> operators = CompiledClasses.implementationsOf(AUTHORITY, classes);

    final Set<String> held = new TreeSet<>();
    final Set<String> notNamed = new TreeSet<>();
    for (final String operator : operators) {
      final ClassNode node = new ClassNode();
      new ClassReader(classes.get(operator + ".class")).accept(node, ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES);
      for (final FieldNode field : node.fields)
        if ((field.access & (Opcodes.ACC_STATIC | Opcodes.ACC_SYNTHETIC)) == 0 && holdsAnOperator(field, operators)) {
          final String key = operator.substring(operator.lastIndexOf('/') + 1) + "." + field.name;
          held.add(key);
          if (!readByGetInputs(node, field))
            notNamed.add(key);
        }
    }

    assertThat(held).as("the census must reach the fields of the implementations of " + AUTHORITY + ", a list of them included")
        .contains("CartesianProduct.right", "SeekOrWalkExpand.farSeek", "NodeByLabelDisjunctionIndexSeek.perRootSeeks");
    assertThat(notNamed).as("fields that hold an operator PhysicalOperator#getInputs() does not name: return it there, or the index "
        + "reads under it keep streaming in a statement that writes the index. The reviewed ones no longer listed are stale")
        .containsExactlyInAnyOrderElementsOf(REVIEWED.keySet());
  }

  private static boolean holdsAnOperator(final FieldNode field, final Set<String> operators) {
    final Matcher names = CLASS_NAME.matcher(field.signature != null ? field.signature : field.desc);
    while (names.find())
      if (operators.contains(names.group(1)))
        return true;
    return false;
  }

  private static boolean readByGetInputs(final ClassNode node, final FieldNode field) {
    for (final MethodNode method : node.methods)
      if ("getInputs".equals(method.name))
        for (final AbstractInsnNode insn : method.instructions)
          if (insn instanceof FieldInsnNode read && read.getOpcode() == Opcodes.GETFIELD && field.name.equals(read.name))
            return true;
    return false;
  }
}
