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
package com.arcadedb.function.sql.misc;

import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.ArcadeDBException;
import com.arcadedb.exception.ArithmeticErrorException;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.function.sql.SQLFunctionAbstract;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.stream.Collectors;

/**
 * This is able to invoke a static method using reflection. If contains more than one {@link Method} it tries
 * to pick the one that better fits the input parameters.
 *
 * @author Fabrizio Fortino
 */
public class SQLStaticReflectiveFunction extends SQLFunctionAbstract {

  private static final Map<Class<?>, Class<?>> PRIMITIVE_TO_WRAPPER = new HashMap<>();

  static {
    PRIMITIVE_TO_WRAPPER.put(Boolean.TYPE, Boolean.class);
    PRIMITIVE_TO_WRAPPER.put(Byte.TYPE, Byte.class);
    PRIMITIVE_TO_WRAPPER.put(Character.TYPE, Character.class);
    PRIMITIVE_TO_WRAPPER.put(Short.TYPE, Short.class);
    PRIMITIVE_TO_WRAPPER.put(Integer.TYPE, Integer.class);
    PRIMITIVE_TO_WRAPPER.put(Long.TYPE, Long.class);
    PRIMITIVE_TO_WRAPPER.put(Double.TYPE, Double.class);
    PRIMITIVE_TO_WRAPPER.put(Float.TYPE, Float.class);
    PRIMITIVE_TO_WRAPPER.put(Void.TYPE, Void.TYPE);
  }

  private static final Map<Class<?>, Class<?>> WRAPPER_TO_PRIMITIVE = new HashMap<>();

  static {
    for (final Map.Entry<Class<?>, Class<?>> entry : PRIMITIVE_TO_WRAPPER.entrySet()) {
      if (!entry.getKey().equals(entry.getValue())) {
        WRAPPER_TO_PRIMITIVE.put(entry.getValue(), entry.getKey());
      }
    }
  }

  private static final Map<Class<?>, Integer> PRIMITIVE_WEIGHT = new HashMap<>();

  static {
    PRIMITIVE_WEIGHT.put(boolean.class, 1);
    PRIMITIVE_WEIGHT.put(char.class, 2);
    PRIMITIVE_WEIGHT.put(byte.class, 3);
    PRIMITIVE_WEIGHT.put(short.class, 4);
    PRIMITIVE_WEIGHT.put(int.class, 5);
    PRIMITIVE_WEIGHT.put(long.class, 6);
    PRIMITIVE_WEIGHT.put(float.class, 7);
    PRIMITIVE_WEIGHT.put(double.class, 8);
    PRIMITIVE_WEIGHT.put(void.class, 9);
  }

  private final Method[] methods;

  public SQLStaticReflectiveFunction(final String name, final Method... methods) {
    super(name);
    this.methods = methods;
    // we need to sort the methods by parameters type to return the closest overloaded method
    Arrays.sort(methods, (m1, m2) -> {
      final Class<?>[] m1Params = m1.getParameterTypes();
      final Class<?>[] m2Params = m2.getParameterTypes();

      int c = m1Params.length - m2Params.length;
      if (c == 0) {
        for (int i = 0; i < m1Params.length; i++) {
          if (m1Params[i].isPrimitive() && m2Params[i].isPrimitive() && !m1Params[i].equals(m2Params[i])) {
            c += PRIMITIVE_WEIGHT.get(m1Params[i]) - PRIMITIVE_WEIGHT.get(m2Params[i]);
          }
        }
      }

      return c;
    });
  }

  @Override
  public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
      final CommandContext context) {

    // NULL-SAFE: THE DIAGNOSTIC IS EXACTLY THE PATH A NULL ARGUMENT REACHES, AND IT USED TO RAISE AN NPE OF ITS OWN (#9986)
    final Supplier<String> paramsPrettyPrint = () -> Arrays.stream(params)
        .map(p -> p + " [ " + (p == null ? "null" : p.getClass().getName()) + " ]")
        .collect(Collectors.joining(", ", "(", ")"));

    // AN INTEGER OR A LONG TAKES A DOUBLE OVERLOAD FIRST: A FLOAT KEEPS 24 BITS, AND THE FLOAT OVERLOADS SORT BEFORE THE DOUBLE
    // ONES, SO math_round(123456789) READ round(float) AND ANSWERED 123456792 (#14586). A METHOD THAT ONLY TAKES A FLOAT (A
    // CLASS REGISTERED THROUGH SQLFunctionReflectionFactory.register) IS STILL REACHED BY THE SECOND, LENIENT PASS
    Method method = pickMethod(params, false);
    if (method == null)
      method = pickMethod(params, true);

    if (method == null) {
      // A null where the only overloads its other arguments fit want a primitive is SQL's NULL in, NULL out -
      // math_abs(null) is null - not a missing function. It used to be invoked anyway and fail in Method.invoke,
      // logging a SEVERE line per row on its way to the same null. A non-null argument no overload takes is still
      // reported, null or no null beside it.
      if (containsNull(params) && hasOverloadMatchingNonNullArguments(params))
        return null;
      throw new CommandParsingException("Unable to find a function for " + name + paramsPrettyPrint.get());
    }

    // FROM HERE THE STATEMENT PARSED AND THE OVERLOAD IS PICKED: A FAILURE IS AN EXECUTION ERROR, NEVER A PARSING ONE (#12445)
    try {
      return method.invoke(null, params);
    } catch (final InvocationTargetException e) {
      throw targetFault(e.getCause(), paramsPrettyPrint);
    } catch (final ReflectiveOperationException e) {
      throw new CommandExecutionException("Error executing function " + name + paramsPrettyPrint.get(), e);
    } catch (final IllegalArgumentException x) {
      LogManager.instance().log(this, Level.SEVERE, "Error executing function %s", x, name);

      return null; //if a function fails for given input, just return null to avoid breaking the query execution
    }

  }

  /**
   * The exception to raise for a fault the invoked method threw. An engine exception already says what failed and is
   * raised as itself, an {@link Error} is never wrapped, an arithmetic fault ({@code Math.addExact} overflowing,
   * {@code Math.floorDiv} by zero) is the {@link ArithmeticErrorException} the operators raise for the same fault, and
   * anything else is an execution error that carries it.
   */
  private RuntimeException targetFault(final Throwable fault, final Supplier<String> paramsPrettyPrint) {
    if (fault instanceof ArcadeDBException engineException)
      return engineException;
    if (fault instanceof Error error)
      throw error;

    final String message = "Error executing function " + name + paramsPrettyPrint.get() + ": " + fault;
    if (fault instanceof ArithmeticException)
      return new ArithmeticErrorException(message, fault);
    return new CommandExecutionException(message, fault);
  }

  @Override
  public String getSyntax() {
    return this.getName();
  }

  /**
   * The first overload, in the sorted order, that takes every argument. With {@code integralIntoFloat} false an INTEGER or a
   * LONG argument does not fit a {@code float} parameter, so it reaches the {@code double} overload when there is one.
   */
  private Method pickMethod(final Object[] params, final boolean integralIntoFloat) {
    for (final Method m : methods) {
      final Class<?>[] parameterTypes = m.getParameterTypes();
      if (params.length == parameterTypes.length) {
        boolean match = true;
        for (int i = 0; i < parameterTypes.length; i++) {
          // A NULL FITS ONLY A REFERENCE PARAMETER: Method.invoke CANNOT UNBOX IT INTO A PRIMITIVE
          final boolean fits = params[i] == null ?
              !parameterTypes[i].isPrimitive() :
              isAssignable(params[i].getClass(), parameterTypes[i], integralIntoFloat);
          if (!fits) {
            match = false;
            break;
          }
        }

        if (match) {
          return m;
        }
      }
    }

    return null;
  }

  /** Whether an overload of the right arity accepts every non-null argument, whatever its null positions want. */
  private boolean hasOverloadMatchingNonNullArguments(final Object[] params) {
    for (final Method m : methods) {
      final Class<?>[] parameterTypes = m.getParameterTypes();
      if (parameterTypes.length != params.length)
        continue;

      boolean match = true;
      for (int i = 0; i < parameterTypes.length; i++)
        // THE LENIENT RULE: IT ACCEPTS WHATEVER EITHER PASS OF pickMethod ACCEPTS
        if (params[i] != null && !isAssignable(params[i].getClass(), parameterTypes[i], true)) {
          match = false;
          break;
        }

      if (match)
        return true;
    }
    return false;
  }

  private static boolean containsNull(final Object[] params) {
    for (final Object p : params)
      if (p == null)
        return true;
    return false;
  }

  private static boolean isAssignable(final Class<?> iFromClass, final Class<?> iToClass, final boolean integralIntoFloat) {
    // handle autoboxing
    final BiFunction<Class<?>, Class<?>, Class<?>> autoboxer = (from, to) -> {
      if (from.isPrimitive() && !to.isPrimitive()) {
        return PRIMITIVE_TO_WRAPPER.get(from);
      } else if (to.isPrimitive() && !from.isPrimitive()) {
        return WRAPPER_TO_PRIMITIVE.get(from);
      } else
        return from;
    };

    final Class<?> fromClass = autoboxer.apply(iFromClass, iToClass);

    if (fromClass == null) {
      return false;
    } else if (fromClass.equals(iToClass)) {
      return true;
    } else if (fromClass.isPrimitive()) {
      if (!iToClass.isPrimitive()) {
        return false;
      } else if (Integer.TYPE.equals(fromClass)) {
        // into a float only when asked: a float holds 24 bits, so math_round(123456789) read round(float) and answered 123456792.
        // The double overload every such Math method has holds the whole int, and a Float argument still takes the float one
        return Long.TYPE.equals(iToClass) || Double.TYPE.equals(iToClass) || (integralIntoFloat && Float.TYPE.equals(iToClass));
      } else if (Long.TYPE.equals(fromClass)) {
        // as the int above, and a long is rounded by a float to 24 bits: math_round(1700000000000) read round(float) too and
        // answered Integer.MAX_VALUE, the saturated int that overload returns
        return Double.TYPE.equals(iToClass) || (integralIntoFloat && Float.TYPE.equals(iToClass));
      } else if (Boolean.TYPE.equals(fromClass)) {
        return false;
      } else if (Double.TYPE.equals(fromClass)) {
        return false;
      } else if (Float.TYPE.equals(fromClass)) {
        return Double.TYPE.equals(iToClass);
      } else if (Character.TYPE.equals(fromClass)) {
        return Integer.TYPE.equals(iToClass) || Long.TYPE.equals(iToClass) || Float.TYPE.equals(iToClass) || Double.TYPE.equals(iToClass);
      } else if (Short.TYPE.equals(fromClass)) {
        return Integer.TYPE.equals(iToClass) || Long.TYPE.equals(iToClass) || Float.TYPE.equals(iToClass) || Double.TYPE.equals(iToClass);
      } else if (Byte.TYPE.equals(fromClass)) {
        return Short.TYPE.equals(iToClass) || Integer.TYPE.equals(iToClass) || Long.TYPE.equals(iToClass) || Float.TYPE.equals(iToClass) || Double.TYPE.equals(
            iToClass);
      }
      // this should never happen
      return false;
    }
    return iToClass.isAssignableFrom(fromClass);
  }

}
