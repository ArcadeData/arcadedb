#!/usr/bin/env bash
#
# Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
# SPDX-License-Identifier: Apache-2.0
#
set -euo pipefail

# Exercise the build policy on every architecture, including hosts without native-image.
cd "$(dirname "$0")/../.."
src=main/resources/com/arcadedb/nativeimage
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
javac -d "$tmp" main/java/com/arcadedb/nativeimage/VectorKernelTargets.java test/scripts/VectorKernelTargetsTest.java
java -ea -cp "$tmp" com.arcadedb.nativeimage.VectorKernelTargetsTest

case "$(uname -m)" in
  x86_64|amd64) ;;
  *) echo "Skipping x86-64 kernel checks on $(uname -m)"; exit 0 ;;
esac
cc=("${CC:-cc}" -std=c99 -O3 -ffp-contract=fast -fPIC -march=x86-64 -Wall -Wextra -Werror)
"${cc[@]}" -mavx2 -mfma -DARCADEDB_AVX2 -c "$src/vector-kernels.c" -o "$tmp/avx2.o"
"${cc[@]}" -mavx512f -mavx512bw -mavx512dq -mavx512vl -mfma -mprefer-vector-width=512 -DARCADEDB_AVX512 \
  -c "$src/vector-kernels.c" -o "$tmp/avx512.o"
"${cc[@]}" -I"$src" test/c/vector-dispatch.c "$tmp/avx2.o" "$tmp/avx512.o" -o "$tmp/check"
"$tmp/check"
