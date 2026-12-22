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

package com.pankaj.koredb.foundation

/**
 * Controls how [SSTableReader] performs disk I/O for immutable SSTable segments.
 */
enum class SSTableIoMode {
    /**
     * Automatically uses memory-mapped I/O when explicit off-heap unmapping is supported by the
     * runtime and mapping succeeds; otherwise falls back to reflection-free [FILE_CHANNEL] (`pread`).
     */
    AUTO,

    /**
     * Prefers [java.nio.MappedByteBuffer] for zero-copy reads (still falls back to [FILE_CHANNEL]
     * if `FileChannel.map` fails due to virtual address exhaustion or runtime restrictions).
     */
    MMAP,

    /**
     * 100% reflection-free positional [java.nio.channels.FileChannel] (`pread`) mode.
     * Never allocates a `MappedByteBuffer` and never invokes hidden cleaner APIs.
     */
    FILE_CHANNEL
}
