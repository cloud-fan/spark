/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.types.variant

import java.nio.charset.StandardCharsets

import org.scalatest.funsuite.AnyFunSuite // scalastyle:ignore funsuite

import org.apache.spark.SparkRuntimeException
import org.apache.spark.types.variant.VariantUtil._

class VariantUtilSuite extends AnyFunSuite { // scalastyle:ignore funsuite
  // Metadata with 4-byte offsets: the header, the key count, the offsets, then the key bytes.
  private def metadata(numKeys: Int, offsets: Seq[Int], keys: String): Array[Byte] = {
    def int4(value: Int): Array[Byte] =
      Array.tabulate(4)(index => ((value >>> (8 * index)) & 0xff).toByte)
    Array((VERSION | (3 << 6)).toByte) ++ int4(numKeys) ++ offsets.flatMap(int4) ++
      keys.getBytes(StandardCharsets.UTF_8)
  }

  test("getMetadataKey rejects a key count that overflows the string start") {
    val valid = metadata(2, Seq(0, 1, 2), "ab")
    assert(getMetadataKey(valid, 0) == "a")
    assert(getMetadataKey(valid, 1) == "b")
    // A key count near Int.MaxValue used to wrap the string start around in int arithmetic, so the
    // lookup returned a byte of the key count as the key instead of failing.
    val forged = metadata(Int.MaxValue - 1, Seq(0, 1), "a")
    val e = intercept[SparkRuntimeException](getMetadataKey(forged, 0))
    assert(e.getCondition == "MALFORMED_VARIANT")
  }
}
