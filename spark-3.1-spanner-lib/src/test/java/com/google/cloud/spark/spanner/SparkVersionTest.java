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

import static com.google.common.truth.Truth.assertThat;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class SparkVersionTest {

  @Test
  public void testComparesMajorAndMinorVersions() {
    assertThat(SparkVersion.isAtLeast("3.3.0", "3.3")).isTrue();
    assertThat(SparkVersion.isAtLeast("3.5.7", "3.3")).isTrue();
    assertThat(SparkVersion.isAtLeast("4.0.1", "3.3")).isTrue();
    assertThat(SparkVersion.isAtLeast("4.1.0-preview2", "4.1")).isTrue();
    assertThat(SparkVersion.isAtLeast("3.2.4", "3.3")).isFalse();
    assertThat(SparkVersion.isAtLeast("3.5.7", "4.1")).isFalse();
  }
}
