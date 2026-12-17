/*
 * Copyright (c) 2026, NVIDIA CORPORATION.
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
 */

package org.apache.spark.sql.rapids

import java.io.File
import java.nio.file.Files

import scala.io.Source

import com.nvidia.spark.rapids.{ShuffleCleanupManager, ShuffleCleanupStats}
import org.scalatest.funsuite.AnyFunSuite

import org.apache.spark.{SparkConf, SparkContext}

/**
 * Research-only probe: the driver-side cost of one cleanup report, through a real listener bus
 * and event log, for an acknowledgment (no event), a measured zero, and a measured nonzero.
 */
class ShuffleCleanupEventCostProbe extends AnyFunSuite {
  private val batch = 5000
  private val rounds = 10

  test("cleanup report cost probe") {
    val dir = Files.createTempDirectory("cleanup-event-log").toFile
    val conf = new SparkConf().setMaster("local[1]").setAppName("cleanup-event-cost")
      .set("spark.eventLog.enabled", "true")
      .set("spark.eventLog.dir", dir.toURI.toString)
      .set("spark.ui.enabled", "false")
    val sc = new SparkContext(conf)
    val manager = new ShuffleCleanupManager(
      clock = () => System.currentTimeMillis(),
      postEvent = e => sc.listenerBus.post(e),
      driverStep = _ => true,
      cleanupIntervalMs = 3600000L)
    var shuffleId = 0

    def timed(make: Int => ShuffleCleanupStats): Double = {
      val samples = (1 to rounds).map { _ =>
        val start = System.nanoTime()
        var i = 0
        while (i < batch) {
          shuffleId += 1
          manager.handleStats("1", Array(make(shuffleId)))
          i += 1
        }
        val ns = System.nanoTime() - start
        sc.listenerBus.waitUntilEmpty()
        ns.toDouble / batch
      }.sorted
      samples(samples.length / 2)
    }

    try {
      // warm-up of all three paths
      timed(id => ShuffleCleanupStats(id, 0L, 0L, acknowledgmentOnly = true))
      timed(id => ShuffleCleanupStats(id, 0L, 0L))
      timed(id => ShuffleCleanupStats(id, 4096L, 0L))
      val ack = timed(id => ShuffleCleanupStats(id, 0L, 0L, acknowledgmentOnly = true))
      val zero = timed(id => ShuffleCleanupStats(id, 0L, 0L))
      val nonzero = timed(id => ShuffleCleanupStats(id, 4096L, 0L))
      println(f"PROBE median ns per report: acknowledgment=$ack%.1f " +
        f"measuredZero=$zero%.1f measuredNonzero=$nonzero%.1f")
    } finally {
      manager.shutdown()
      sc.stop()
    }

    val logs = dir.listFiles().filter(_.isFile)
    assert(logs.length == 1, logs.mkString(", "))
    val lines = {
      val src = Source.fromFile(logs.head, "UTF-8")
      try src.getLines().toList finally src.close()
    }
    val events = lines.filter(_.contains("SparkRapidsShuffleDiskSavingsEvent"))
    val zeroLines = events.filter(_.contains("\"bytesFromMemory\":0,"))
    // every measured report reached the event log: 2 warm-up + 2 timed passes of measured kinds
    assertResult(4 * batch * rounds)(events.size)
    println(s"PROBE event-log lines: ${events.size}, of which measured zero: ${zeroLines.size}")
    println(s"PROBE bytes per measured-zero line: ${zeroLines.head.getBytes("UTF-8").length + 1}")
    println(s"PROBE sample line: ${zeroLines.head}")
    deleteRecursively(dir)
  }

  private def deleteRecursively(f: File): Unit = {
    Option(f.listFiles()).foreach(_.foreach(deleteRecursively))
    f.delete()
  }
}
