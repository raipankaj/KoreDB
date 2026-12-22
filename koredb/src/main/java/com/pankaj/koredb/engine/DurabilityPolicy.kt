/*
 * Copyright 2026 KoreDB Authors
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

package com.pankaj.koredb.engine

/**
 * Controls when Write-Ahead Log (WAL) writes are flushed (`fsync`) to physical storage.
 */
sealed class DurabilityPolicy {
    /**
     * Fastest mode: appends writes to the WAL OS page cache without calling `fsync` per write.
     * Writes survive application crashes; `fsync` runs on `urgent = true`, `flushHardware()`,
     * graceful `close()`, and Android `TRIM_MEMORY_UI_HIDDEN`.
     */
    data object OsBuffered : DurabilityPolicy()

    /**
     * Balanced durability: periodically calls `fsync` on a background coroutine every [intervalMs]
     * milliseconds when new writes have occurred since the previous sync.
     */
    data class PeriodicSync(val intervalMs: Long = 100L) : DurabilityPolicy() {
        init {
            require(intervalMs > 0L) { "PeriodicSync intervalMs must be > 0, got $intervalMs" }
        }
    }

    /**
     * Strictest durability: forces a physical `fsync` on every `writeBatchRaw`, `writeBatchDirect`,
     * and MVCC transaction commit.
     */
    data object SyncAlways : DurabilityPolicy()
}
