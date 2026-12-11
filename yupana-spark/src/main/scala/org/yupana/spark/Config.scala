/*
 * Copyright 2019 Rusexpertiza LLC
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

package org.yupana.spark

import org.apache.hadoop.hbase.io.compress.Compression.Algorithm
import org.yupana.core.TsdbConfig
import org.yupana.settings.Settings

class Config(@transient val settings: Settings) extends TsdbConfig with Serializable {
  val hbaseZookeeper: String = settings("hbase.zookeeper")
  val hbaseTimeout: Int = settings("analytics.tsdb.rollup-job.hbase.timeout", 900000) // 15 minutes
  val hbaseNamespace: String = settings("tsdb.hbase.namespace", "default")

  val addHdfsToConfiguration: Boolean = settings("analytics.jobs.add-hdfs-to-configuration", default = false)

  override val extractBatchSize: Int = settings("analytics.tsdb.extract-batch-size", 10000)

  override val putBatchSize: Int = settings("analytics.tsdb.put-batch-size", 10000)

  override val collectMetrics: Boolean = settings("analytics.tsdb.collect-metrics", default = true)

  override val metricsUpdateInterval: Int = settings("analytics.tsdb.metrics-update-interval", 30000)

  override val putEnabled: Boolean = true

  override val maxRegions: Int = settings("spark.hbase.regions.initial.max", 50)

  override val compression: String = settings("tsdb.hbase.compression", Algorithm.SNAPPY.getName)

  override val reduceLimit: Int = Int.MaxValue

  override val needCheckSchema: Boolean = true

  val minHBaseScanPartitions: Int = settings("analytics.tsdb.spark.min-hbase-scan-partitions", 50)

  override val dbEngine: String = settings("analytics.tsdb.db-engine", "hbase")
}
