// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.google.cloud.spark.spanner;

import com.google.common.annotations.VisibleForTesting;

/** Compares the version of the Spark runtime with the versions that connector features need. */
public final class SparkVersion {

  private static final String RUNNING = org.apache.spark.package$.MODULE$.SPARK_VERSION();

  private SparkVersion() {}

  /** Returns whether the running Spark version is at least {@code minimum}, such as "3.3". */
  public static boolean isAtLeast(String minimum) {
    return isAtLeast(RUNNING, minimum);
  }

  @VisibleForTesting
  static boolean isAtLeast(String running, String minimum) {
    int[] have = majorMinor(running);
    int[] need = majorMinor(minimum);
    return have[0] != need[0] ? have[0] > need[0] : have[1] >= need[1];
  }

  /** Parses the major and minor numbers of a version such as 3.5.7 or 4.1.0-preview2. */
  private static int[] majorMinor(String version) {
    String[] parts = version.split("[.-]", 3);
    try {
      return new int[] {
        Integer.parseInt(parts[0]), parts.length > 1 ? Integer.parseInt(parts[1]) : 0
      };
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("Unexpected Spark version: " + version, e);
    }
  }
}
