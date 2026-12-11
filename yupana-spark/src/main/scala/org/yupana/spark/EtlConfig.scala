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

import org.yupana.settings.Settings

class EtlConfig(settings: Settings) extends Config(settings) {
  val hbaseWriteBufferSize: Option[Long] =
    settings.opt[String]("hbase.write.buffer").map(_.trim).filter(_.nonEmpty).map(_.toLong)

  val putIntoInvertedIndex: Boolean = settings("tsd.etl.load-inverted-index", default = false)

  override val putEnabled: Boolean = true
}
