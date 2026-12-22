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
 * An iterator for traversing the key-value pairs within a single SSTable.
 * Works seamlessly in both [SSTableIoMode.MMAP] and reflection-free [SSTableIoMode.FILE_CHANNEL] modes.
 */
class SSTableIterator(
    private val reader: SSTableReader,
    override val priority: Int,
    startOffset: Int = 0,
    private var startKey: ByteArray? = null,
    private val endKey: ByteArray? = null
) : KoreIterator {

    private val cursor: SSTableReader.SSTableCursor = reader.createCursor(startOffset)
    private val dataEndOffset: Long = cursor.dataEndOffset

    override var currentKey: ByteArray? = null
        private set

    // Store metadata for lazy and sequential value loading
    private var valueOffset: Long = -1L
    private var valueSize: Int = -1
    private var valueRead: Boolean = false

    init {
        advance()
    }

    override fun value(): ByteArray? {
        if (valueOffset == -1L) return null
        if (valueSize == 0) return EMPTY_BYTE_ARRAY

        val valueBytes = cursor.readBytesExact(valueOffset, valueSize)
        valueRead = true
        cursor.seek(valueOffset + valueSize.toLong())
        return if (currentKey != null && SSTable.isVectorKey(currentKey!!)) valueBytes else reader.decompressValue(valueBytes)
    }

    /**
     * Advances the iterator to the next key-value pair.
     */
    override fun advance(): Boolean {
        if (valueOffset != -1L && !valueRead) {
            cursor.seek(valueOffset + valueSize.toLong())
        }

        while (cursor.position < dataEndOffset) {
            val recordOffset = cursor.position
            val packed = cursor.readRecordHeader()
            val keySize = (packed ushr 32).toInt()
            val vSize = (packed and 0xFFFFFFFFL).toInt()
            val keyOffset = recordOffset + 8L

            // 1. Skip keys before startKey
            val sk = startKey
            if (sk != null) {
                val cmp = cursor.compareKeyAt(keyOffset, keySize, sk)
                if (cmp < 0) {
                    cursor.seek(keyOffset + keySize.toLong() + vSize.toLong())
                    continue
                }
                startKey = null
            }

            // 2. Early termination if we've passed the exclusive endKey
            if (endKey != null) {
                val cmp = cursor.compareKeyAt(keyOffset, keySize, endKey)
                if (cmp >= 0) {
                    break
                }
            }

            currentKey = cursor.readBytesExact(keyOffset, keySize)
            valueOffset = keyOffset + keySize.toLong()
            valueSize = vSize
            valueRead = false
            cursor.seek(valueOffset)
            return true
        }

        currentKey = null
        valueOffset = -1L
        valueSize = -1
        valueRead = false
        cursor.seek(dataEndOffset)
        return false
    }

    companion object {
        private val EMPTY_BYTE_ARRAY = ByteArray(0)
    }
}
