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

import com.pankaj.koredb.core.VectorMath
import java.io.Closeable
import java.io.File
import java.io.RandomAccessFile
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.MappedByteBuffer
import java.nio.channels.FileChannel
import java.util.PriorityQueue
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

/**
 * A high-performance reader for Sorted String Tables (SSTables).
 *
 * Supports both zero-copy memory-mapped I/O ([SSTableIoMode.MMAP]) and a 100% reflection-free
 * positional [FileChannel] (`pread`) fallback ([SSTableIoMode.FILE_CHANNEL]) for runtimes where
 * explicit buffer unmapping is unavailable or virtual address space is constrained.
 */
class SSTableReader(
    val file: File,
    var blockCache: BlockCache? = null,
    val ioMode: SSTableIoMode = SSTableIoMode.AUTO
) : Closeable {

    var level: Int = 0

    private val raf: RandomAccessFile
    private val channel: FileChannel
    private val fileLength: Long
    private val mappedBuffer: MappedByteBuffer?
    val activeIoMode: SSTableIoMode
    private val bloomFilter: BloomFilter

    /**
     * The byte offset identifying where the data section ends and the metadata begins.
     */
    val dataEndOffset: Long

    var minKey: ByteArray? = null
        private set
    var maxKey: ByteArray? = null
        private set

    // Sparse index structures for accelerated block-level lookups.
    private val blockKeys = mutableListOf<ByteArray>()
    private val blockOffsets = mutableListOf<Int>()
    val compressionCodec: com.pankaj.koredb.compression.CompressionCodec
    private val fileCachePrefix: String = "${file.name}:"

    init {
        raf = RandomAccessFile(file, "r")
        channel = raf.channel
        var localMapped: MappedByteBuffer? = null
        try {
            fileLength = channel.size()
            if (fileLength < 16L) {
                throw IllegalStateException("Corrupt SSTable: File header/footer missing in ${file.name}")
            }

            // Read the 16-byte metadata footer via positional FileChannel read
            val footerBuf = readBytesExact(channel, fileLength - 16L, 16)
            footerBuf.order(ByteOrder.LITTLE_ENDIAN)
            val bloomFilterOffset = footerBuf.long
            val versionAndCodec = footerBuf.int
            val magicNumber = footerBuf.int

            if (magicNumber != SSTable.MAGIC_NUMBER) {
                throw IllegalStateException("Corrupt SSTable: Invalid Magic Number in ${file.name}")
            }

            val version = versionAndCodec and 0x00FFFFFF
            if (version != SSTable.VERSION_V1) {
                throw UnsupportedOperationException("Unsupported SSTable version: $version. Please upgrade KoreDB.")
            }

            val codecType = ((versionAndCodec ushr 24) and 0xFF).toByte()
            compressionCodec = com.pankaj.koredb.compression.CompressionCodec.fromType(codecType)

            if (bloomFilterOffset < 0L || bloomFilterOffset > fileLength - 16L) {
                throw IllegalStateException("Corrupt SSTable: Invalid Bloom filter offset $bloomFilterOffset in ${file.name}")
            }
            val bfSectionLong = (fileLength - 16L) - bloomFilterOffset
            if (bfSectionLong < 8L || bfSectionLong > MAX_BLOOM_SECTION_BYTES) {
                throw IllegalStateException("Corrupt SSTable: Invalid Bloom filter section size $bfSectionLong in ${file.name}")
            }

            val bfSectionBuf = readBytesExact(channel, bloomFilterOffset, bfSectionLong.toInt())
            bfSectionBuf.order(ByteOrder.LITTLE_ENDIAN)
            val bitSize = bfSectionBuf.int
            val hashFunctions = bfSectionBuf.int
            val bfByteSize = bfSectionBuf.remaining()
            if (bitSize < 0 || hashFunctions < 0 || bfByteSize < 0) {
                throw IllegalStateException("Corrupt SSTable: Invalid Bloom filter metadata in ${file.name}")
            }
            val bfBytes = ByteArray(bfByteSize)
            bfSectionBuf.get(bfBytes)

            bloomFilter = BloomFilter.fromByteArray(bitSize, hashFunctions, bfBytes)
            dataEndOffset = bloomFilterOffset

            // Decide I/O mode: MMAP when allowed & available, otherwise reflection-free FILE_CHANNEL
            val shouldTryMmap = when (ioMode) {
                SSTableIoMode.FILE_CHANNEL -> false
                SSTableIoMode.MMAP -> true
                SSTableIoMode.AUTO -> isExplicitUnmapSupported
            }
            if (shouldTryMmap && fileLength <= Int.MAX_VALUE.toLong()) {
                localMapped = try {
                    channel.map(FileChannel.MapMode.READ_ONLY, 0, fileLength).apply {
                        order(ByteOrder.LITTLE_ENDIAN)
                    }
                } catch (_: Throwable) {
                    null
                }
            }
            mappedBuffer = localMapped
            activeIoMode = if (localMapped != null) SSTableIoMode.MMAP else SSTableIoMode.FILE_CHANNEL

            buildSparseIndex()
        } catch (t: Throwable) {
            unmapBuffer(localMapped)
            try { channel.close() } catch (_: Exception) {}
            try { raf.close() } catch (_: Exception) {}
            throw t
        }
    }

    fun decompressValue(bytes: ByteArray): ByteArray {
        return if (bytes.isEmpty()) bytes else compressionCodec.decompress(bytes)
    }

    private fun buildSparseIndex() {
        if (dataEndOffset == 0L) return
        val local = mappedBuffer
        if (local != null) {
            local.position(0)
            var count = 0
            var bytesSinceLastIndex = 0
            val endInt = dataEndOffset.toInt()

            while (local.position() < endInt) {
                val currentPos = local.position()
                if (currentPos + 8L > dataEndOffset) {
                    throw IllegalStateException("Corrupt SSTable: Truncated record header in ${file.name}")
                }
                val keySize = local.getInt()
                val valueSize = local.getInt()
                val nextPosLong = currentPos.toLong() + 8L + keySize.toLong() + valueSize.toLong()
                if (keySize < 0 || valueSize < 0 || nextPosLong > dataEndOffset) {
                    throw IllegalStateException("Corrupt SSTable: Invalid record length (k=$keySize, v=$valueSize) in ${file.name}")
                }
                val nextPos = nextPosLong.toInt()

                val isFirst = currentPos == 0
                if (isFirst || count % 128 == 0 || bytesSinceLastIndex >= 256 * 1024) {
                    val keyBytes = ByteArray(keySize)
                    local.get(keyBytes)
                    blockKeys.add(keyBytes)
                    blockOffsets.add(currentPos)
                    if (isFirst) minKey = keyBytes
                    local.position(nextPos)
                    bytesSinceLastIndex = 0
                } else {
                    local.position(nextPos)
                    bytesSinceLastIndex += 8 + keySize + valueSize
                }

                if (nextPos == endInt) {
                    local.position(currentPos + 8)
                    val keyBytes = ByteArray(keySize)
                    local.get(keyBytes)
                    maxKey = keyBytes
                    local.position(endInt)
                }
                count++
            }
            return
        }

        // Reflection-free FILE_CHANNEL sparse index scan using a 64 KB sliding window
        val cursor = ChannelCursor(channel, dataEndOffset, 0)
        var count = 0
        var bytesSinceLastIndex = 0
        var lastKeyOffset = -1L
        var lastKeySize = 0
        while (cursor.pos < dataEndOffset) {
            val currentPos = cursor.pos
            if (currentPos + 8L > dataEndOffset) {
                throw IllegalStateException("Corrupt SSTable: Truncated record header in ${file.name}")
            }
            val keySize = cursor.readIntAt(currentPos)
            val valueSize = cursor.readIntAt(currentPos + 4L)
            val nextPos = currentPos + 8L + keySize.toLong() + valueSize.toLong()
            if (keySize < 0 || valueSize < 0 || nextPos > dataEndOffset) {
                throw IllegalStateException("Corrupt SSTable: Invalid record length (k=$keySize, v=$valueSize) in ${file.name}")
            }

            val isFirst = currentPos == 0L
            if (isFirst || count % 128 == 0 || bytesSinceLastIndex >= 256 * 1024) {
                val keyBytes = cursor.readBytesExact(currentPos + 8L, keySize)
                blockKeys.add(keyBytes)
                blockOffsets.add(currentPos.toInt())
                if (isFirst) minKey = keyBytes
                bytesSinceLastIndex = 0
            } else {
                bytesSinceLastIndex += 8 + keySize + valueSize
            }

            lastKeyOffset = currentPos + 8L
            lastKeySize = keySize
            cursor.seek(nextPos)
            count++
        }
        if (lastKeyOffset >= 0L) {
            maxKey = cursor.readBytesExact(lastKeyOffset, lastKeySize)
        }
    }

    private fun findBlockIndex(target: ByteArray): Int {
        if (blockKeys.isEmpty()) return 0
        var low = 0
        var high = blockKeys.size - 1
        var result = 0
        while (low <= high) {
            val mid = (low + high) ushr 1
            val cmp = ByteArrayComparator.compare(blockKeys[mid], target)
            if (cmp <= 0) {
                result = mid
                low = mid + 1
            } else {
                high = mid - 1
            }
        }
        return result
    }

    fun findBlockStartOffset(target: ByteArray): Int {
        if (blockKeys.isEmpty()) return 0
        return blockOffsets[findBlockIndex(target)]
    }

    fun find(targetKey: ByteArray): ByteArray? {
        if (!bloomFilter.mightContain(targetKey)) return null
        if (!retain()) return null
        try {
            val mapped = mappedBuffer
            if (mapped != null) {
                return findInMmap(mapped, targetKey)
            }
            return findInChannel(targetKey)
        } finally {
            release()
        }
    }

    private fun findInMmap(mapped: MappedByteBuffer, targetKey: ByteArray): ByteArray? {
        val localBuffer = mapped.duplicate().order(ByteOrder.LITTLE_ENDIAN) as ByteBuffer
        val startOffset = findBlockStartOffset(targetKey)
        localBuffer.position(startOffset)

        while (localBuffer.position() < dataEndOffset) {
            val recordPos = localBuffer.position()
            val keySize = localBuffer.getInt()
            val valueSize = localBuffer.getInt()
            val keyOffset = recordPos + 8

            val cmp = compareBufferWithKey(localBuffer, keyOffset, keySize, targetKey)
            if (cmp == 0) {
                val cacheKey = "$fileCachePrefix$recordPos"
                val cached = blockCache?.get(cacheKey)
                if (cached != null) return cached

                localBuffer.position(keyOffset + keySize)
                val valueBytes = ByteArray(valueSize)
                localBuffer.get(valueBytes)
                val decompressed = if (SSTable.isVectorKey(targetKey)) valueBytes else decompressValue(valueBytes)
                blockCache?.put(cacheKey, decompressed)
                return decompressed
            } else if (cmp > 0) {
                break
            } else {
                localBuffer.position(keyOffset + keySize + valueSize)
            }
        }
        return null
    }

    private fun findInChannel(targetKey: ByteArray): ByteArray? {
        if (dataEndOffset == 0L) return null
        val blockIdx = findBlockIndex(targetKey)
        val startOffset = if (blockOffsets.isEmpty()) 0 else blockOffsets[blockIdx]
        val blockEndOffset = blockOffsets.getOrNull(blockIdx + 1)?.toLong() ?: dataEndOffset
        val blockLen = blockEndOffset - startOffset.toLong()

        // Fast single-syscall positional block read for normal sparse blocks
        if (blockLen in 1L..BLOCK_READ_THRESHOLD.toLong()) {
            val blockBuf = readBytesExact(channel, startOffset.toLong(), blockLen.toInt())
            blockBuf.order(ByteOrder.LITTLE_ENDIAN)
            while (blockBuf.position() < blockBuf.limit()) {
                val relPos = blockBuf.position()
                val absRecordPos = startOffset + relPos
                val keySize = blockBuf.getInt()
                val valueSize = blockBuf.getInt()
                val keyOffset = relPos + 8

                val cmp = compareBufferWithKey(blockBuf, keyOffset, keySize, targetKey)
                if (cmp == 0) {
                    val cacheKey = "$fileCachePrefix$absRecordPos"
                    val cached = blockCache?.get(cacheKey)
                    if (cached != null) return cached

                    blockBuf.position(keyOffset + keySize)
                    val valueBytes = ByteArray(valueSize)
                    blockBuf.get(valueBytes)
                    val decompressed = if (SSTable.isVectorKey(targetKey)) valueBytes else decompressValue(valueBytes)
                    blockCache?.put(cacheKey, decompressed)
                    return decompressed
                } else if (cmp > 0) {
                    return null
                } else {
                    blockBuf.position(keyOffset + keySize + valueSize)
                }
            }
            return null
        }

        // Giant-record block fallback: stream headers via 64 KB ChannelCursor
        val cursor = ChannelCursor(channel, dataEndOffset, startOffset)
        while (cursor.pos < blockEndOffset) {
            val recordPos = cursor.pos
            val keySize = cursor.readIntAt(recordPos)
            val valueSize = cursor.readIntAt(recordPos + 4L)
            val keyOffset = recordPos + 8L

            val cmp = cursor.compareKeyAt(keyOffset, keySize, targetKey)
            if (cmp == 0) {
                val cacheKey = "$fileCachePrefix$recordPos"
                val cached = blockCache?.get(cacheKey)
                if (cached != null) return cached

                val valueBytes = cursor.readBytesExact(keyOffset + keySize.toLong(), valueSize)
                val decompressed = if (SSTable.isVectorKey(targetKey)) valueBytes else decompressValue(valueBytes)
                blockCache?.put(cacheKey, decompressed)
                return decompressed
            } else if (cmp > 0) {
                return null
            } else {
                cursor.seek(keyOffset + keySize.toLong() + valueSize.toLong())
            }
        }
        return null
    }

    /**
     * Compares two sections of different buffers without allocations using 8-byte word comparisons.
     */
    fun compareBuffers(b1: ByteBuffer, off1: Int, len1: Int, b2: ByteBuffer, off2: Int, len2: Int): Int {
        val minLen = minOf(len1, len2)
        var i = 0
        val longLimit = minLen - 7
        while (i < longLimit) {
            val v1 = java.lang.Long.reverseBytes(b1.getLong(off1 + i))
            val v2 = java.lang.Long.reverseBytes(b2.getLong(off2 + i))
            if (v1 != v2) {
                val xor = v1 xor v2
                val diffByteIndex = java.lang.Long.numberOfLeadingZeros(xor) ushr 3
                val a = b1.get(off1 + i + diffByteIndex).toInt() and 0xFF
                val b = b2.get(off2 + i + diffByteIndex).toInt() and 0xFF
                return a - b
            }
            i += 8
        }
        while (i < minLen) {
            val v1 = b1.get(off1 + i).toInt() and 0xFF
            val v2 = b2.get(off2 + i).toInt() and 0xFF
            if (v1 != v2) return v1 - v2
            i++
        }
        return len1 - len2
    }

    /**
     * Compares a section of the buffer with a given key without allocations using 8-byte word comparisons.
     */
    fun compareBufferWithKey(buffer: ByteBuffer, offset: Int, size: Int, key: ByteArray): Int {
        val minLen = minOf(size, key.size)
        var i = 0
        val longLimit = minLen - 7
        while (i < longLimit) {
            val lv = java.lang.Long.reverseBytes(buffer.getLong(offset + i))
            val rv = readLongBigEndian(key, i)
            if (lv != rv) {
                val xor = lv xor rv
                val diffByteIndex = java.lang.Long.numberOfLeadingZeros(xor) ushr 3
                val a = buffer.get(offset + i + diffByteIndex).toInt() and 0xFF
                val b = key[i + diffByteIndex].toInt() and 0xFF
                return a.compareTo(b)
            }
            i += 8
        }
        while (i < minLen) {
            val a = buffer.get(offset + i).toInt() and 0xFF
            val b = key[i].toInt() and 0xFF
            if (a != b) return a.compareTo(b)
            i++
        }
        return size.compareTo(key.size)
    }

    private fun readLongBigEndian(bytes: ByteArray, offset: Int): Long {
        return ((bytes[offset].toLong() and 0xFFL) shl 56) or
                ((bytes[offset + 1].toLong() and 0xFFL) shl 48) or
                ((bytes[offset + 2].toLong() and 0xFFL) shl 40) or
                ((bytes[offset + 3].toLong() and 0xFFL) shl 32) or
                ((bytes[offset + 4].toLong() and 0xFFL) shl 24) or
                ((bytes[offset + 5].toLong() and 0xFFL) shl 16) or
                ((bytes[offset + 6].toLong() and 0xFFL) shl 8) or
                (bytes[offset + 7].toLong() and 0xFFL)
    }

    /**
     * Returns a read-only [ByteBuffer] snapshot of the SSTable file.
     * In [SSTableIoMode.MMAP] mode this is zero-copy; in [SSTableIoMode.FILE_CHANNEL] mode it
     * reads the file contents into a heap buffer for backward compatibility.
     */
    fun getBufferSnapshot(): ByteBuffer {
        val mapped = mappedBuffer
        if (mapped != null) {
            return mapped.duplicate().order(ByteOrder.LITTLE_ENDIAN).position(0) as ByteBuffer
        }
        return readBytesExact(channel, 0L, fileLength.toInt()).order(ByteOrder.LITTLE_ENDIAN)
    }

    internal fun createCursor(startOffset: Int): SSTableCursor {
        val mapped = mappedBuffer
        return if (mapped != null) {
            MmapCursor(mapped.duplicate().order(ByteOrder.LITTLE_ENDIAN) as ByteBuffer, dataEndOffset, startOffset, this)
        } else {
            ChannelCursor(channel, dataEndOffset, startOffset)
        }
    }

    fun mightContain(key: ByteArray): Boolean {
        return bloomFilter.mightContain(key)
    }

    fun findTopVectors(prefix: ByteArray, query: FloatArray, limit: Int): List<Pair<ByteArray, Float>> {
        if (!retain()) return emptyList()
        try {
            val mapped = mappedBuffer
            if (mapped != null) {
                return findTopVectorsMmap(mapped, prefix, query, limit)
            }
            return findTopVectorsChannel(prefix, query, limit)
        } finally {
            release()
        }
    }

    private fun findTopVectorsMmap(
        mapped: MappedByteBuffer,
        prefix: ByteArray,
        query: FloatArray,
        limit: Int
    ): List<Pair<ByteArray, Float>> {
        val topKHeap = PriorityQueue<Pair<Int, Float>>(compareBy { it.second })
        val queryMag = VectorMath.getMagnitude(query)
        val prefixLen = prefix.size

        val localBuffer = mapped.duplicate().order(ByteOrder.LITTLE_ENDIAN) as ByteBuffer
        val startOffset = findBlockStartOffset(prefix)
        localBuffer.position(startOffset)

        while (localBuffer.position() < dataEndOffset) {
            val startPos = localBuffer.position()
            val keySize = localBuffer.getInt()
            val valueSize = localBuffer.getInt()

            var match = keySize >= prefixLen
            if (match) {
                for (i in 0 until prefixLen) {
                    val bFile = localBuffer.get()
                    if (bFile != prefix[i]) {
                        match = false
                        if ((bFile.toInt() and 0xFF) > (prefix[i].toInt() and 0xFF)) {
                            return finalizeResults(topKHeap, localBuffer)
                        }
                        break
                    }
                }
            }
            if (match) {
                val valueOffset = startPos + 8 + keySize
                val storedMag = localBuffer.getFloat(valueOffset)
                val vectorLength = (valueSize - 4) / 4
                if (query.size == vectorLength) {
                    val dot = VectorMath.dotProduct(query, localBuffer, valueOffset + 4, vectorLength)
                    val score = if (queryMag == 0f || storedMag == 0f) 0f else dot / (queryMag * storedMag)

                    if (score > -1.5f) {
                        if (topKHeap.size < limit) {
                            topKHeap.add(Pair(startPos, score))
                        } else if (score > topKHeap.peek()!!.second) {
                            topKHeap.poll()
                            topKHeap.add(Pair(startPos, score))
                        }
                    }
                }
            }
            localBuffer.position(startPos + 8 + keySize + valueSize)
        }
        return finalizeResults(topKHeap, localBuffer)
    }

    private fun findTopVectorsChannel(
        prefix: ByteArray,
        query: FloatArray,
        limit: Int
    ): List<Pair<ByteArray, Float>> {
        val topKHeap = PriorityQueue<Pair<ByteArray, Float>>(compareBy { it.second })
        val queryMag = VectorMath.getMagnitude(query)
        val prefixLen = prefix.size
        val cursor = ChannelCursor(channel, dataEndOffset, findBlockStartOffset(prefix))

        while (cursor.pos < dataEndOffset) {
            val startPos = cursor.pos
            val keySize = cursor.readIntAt(startPos)
            val valueSize = cursor.readIntAt(startPos + 4L)
            val keyOffset = startPos + 8L
            val nextPos = keyOffset + keySize.toLong() + valueSize.toLong()

            val keyBytes = cursor.readBytesExact(keyOffset, keySize)
            var match = keySize >= prefixLen
            if (match) {
                for (i in 0 until prefixLen) {
                    if (keyBytes[i] != prefix[i]) {
                        match = false
                        if ((keyBytes[i].toInt() and 0xFF) > (prefix[i].toInt() and 0xFF)) {
                            return topKHeap.toList().sortedByDescending { it.second }
                        }
                        break
                    }
                }
            }
            if (match && valueSize >= 4) {
                val valBytes = cursor.readBytesExact(keyOffset + keySize.toLong(), valueSize)
                val valBuf = ByteBuffer.wrap(valBytes).order(ByteOrder.LITTLE_ENDIAN)
                val storedMag = valBuf.getFloat(0)
                val vectorLength = (valueSize - 4) / 4
                if (query.size == vectorLength) {
                    val dot = VectorMath.dotProduct(query, valBuf, 4, vectorLength)
                    val score = if (queryMag == 0f || storedMag == 0f) 0f else dot / (queryMag * storedMag)
                    if (score > -1.5f) {
                        if (topKHeap.size < limit) {
                            topKHeap.add(Pair(keyBytes, score))
                        } else if (score > topKHeap.peek()!!.second) {
                            topKHeap.poll()
                            topKHeap.add(Pair(keyBytes, score))
                        }
                    }
                }
            }
            cursor.seek(nextPos)
        }
        return topKHeap.toList().sortedByDescending { it.second }
    }

    private fun finalizeResults(
        topKHeap: PriorityQueue<Pair<Int, Float>>,
        localBuffer: ByteBuffer
    ): List<Pair<ByteArray, Float>> {
        val finalResults = mutableListOf<Pair<ByteArray, Float>>()
        while (topKHeap.isNotEmpty()) {
            val winner = topKHeap.poll()!!
            localBuffer.position(winner.first)
            val kSize = localBuffer.getInt()
            localBuffer.getInt()
            val keyBytes = ByteArray(kSize)
            localBuffer.get(keyBytes)
            finalResults.add(Pair(keyBytes, winner.second))
        }
        return finalResults.reversed()
    }

    // ========================================================================
    // CURSORS (MMAP & REFLECTION-FREE FILE CHANNEL)
    // ========================================================================

    internal sealed class SSTableCursor(val dataEndOffset: Long) {
        abstract val position: Long
        abstract fun readRecordHeader(): Long // packs (keySize << 32) | (valueSize & 0xFFFFFFFFL)
        abstract fun compareKeyAt(keyOffset: Long, keySize: Int, target: ByteArray): Int
        abstract fun readBytesExact(offset: Long, length: Int): ByteArray
        abstract fun seek(offset: Long)
    }

    internal class MmapCursor(
        private val buffer: ByteBuffer,
        dataEndOffset: Long,
        startOffset: Int,
        private val reader: SSTableReader
    ) : SSTableCursor(dataEndOffset) {
        init {
            buffer.position(startOffset)
        }

        override val position: Long get() = buffer.position().toLong()

        override fun readRecordHeader(): Long {
            val keySize = buffer.getInt()
            val valueSize = buffer.getInt()
            return (keySize.toLong() shl 32) or (valueSize.toLong() and 0xFFFFFFFFL)
        }

        override fun compareKeyAt(keyOffset: Long, keySize: Int, target: ByteArray): Int =
            reader.compareBufferWithKey(buffer, keyOffset.toInt(), keySize, target)

        override fun readBytesExact(offset: Long, length: Int): ByteArray {
            buffer.position(offset.toInt())
            val out = ByteArray(length)
            buffer.get(out)
            return out
        }

        override fun seek(offset: Long) {
            buffer.position(offset.toInt())
        }
    }

    internal class ChannelCursor(
        private val channel: FileChannel,
        dataEndOffset: Long,
        startOffset: Int,
        windowSize: Int = CHANNEL_WINDOW_BYTES
    ) : SSTableCursor(dataEndOffset) {
        private val windowArray = ByteArray(windowSize)
        private val windowBuf: ByteBuffer = ByteBuffer.wrap(windowArray).order(ByteOrder.LITTLE_ENDIAN)
        private var windowStart: Long = -1L
        private var windowEnd: Long = -1L
        var pos: Long = startOffset.toLong()
            private set

        override val position: Long get() = pos

        private fun ensureWindow(offset: Long, minBytes: Int): Boolean {
            if (offset >= windowStart && offset + minBytes <= windowEnd) {
                return true
            }
            if (minBytes > windowArray.size) return false
            val maxRead = minOf(windowArray.size.toLong(), dataEndOffset - offset).toInt()
            if (maxRead <= 0) return false
            windowBuf.clear().limit(maxRead)
            var total = 0
            while (total < maxRead) {
                val n = channel.read(windowBuf, offset + total)
                if (n <= 0) break
                total += n
            }
            windowStart = offset
            windowEnd = offset + total
            return total >= minBytes
        }

        fun readIntAt(offset: Long): Int {
            if (ensureWindow(offset, 4)) {
                return windowBuf.getInt((offset - windowStart).toInt())
            }
            val tmp = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN)
            readChannelFully(channel, tmp, offset)
            tmp.flip()
            return tmp.getInt()
        }

        override fun readRecordHeader(): Long {
            val keySize = readIntAt(pos)
            val valueSize = readIntAt(pos + 4L)
            pos += 8L
            return (keySize.toLong() shl 32) or (valueSize.toLong() and 0xFFFFFFFFL)
        }

        override fun compareKeyAt(keyOffset: Long, keySize: Int, target: ByteArray): Int {
            if (ensureWindow(keyOffset, keySize)) {
                val rel = (keyOffset - windowStart).toInt()
                val minLen = minOf(keySize, target.size)
                for (i in 0 until minLen) {
                    val a = windowArray[rel + i].toInt() and 0xFF
                    val b = target[i].toInt() and 0xFF
                    if (a != b) return a.compareTo(b)
                }
                return keySize.compareTo(target.size)
            }
            val keyBytes = readBytesExact(keyOffset, keySize)
            return ByteArrayComparator.compare(keyBytes, target)
        }

        override fun readBytesExact(offset: Long, length: Int): ByteArray {
            if (length == 0) return ByteArray(0)
            val out = ByteArray(length)
            if (offset >= windowStart && offset + length <= windowEnd) {
                System.arraycopy(windowArray, (offset - windowStart).toInt(), out, 0, length)
                return out
            }
            val dst = ByteBuffer.wrap(out)
            readChannelFully(channel, dst, offset)
            return out
        }

        override fun seek(offset: Long) {
            pos = offset
        }
    }

    // ========================================================================
    // REFERENCE COUNTING & LIFECYCLE
    // ========================================================================

    private val refCount = AtomicInteger(1)
    private val isObsolete = AtomicBoolean(false)
    private val isClosed = AtomicBoolean(false)
    private val isDisposed = AtomicBoolean(false)

    fun retain(): Boolean {
        while (true) {
            val current = refCount.get()
            if (current <= 0) {
                return false
            }
            if (refCount.compareAndSet(current, current + 1)) {
                return true
            }
        }
    }

    fun release() {
        val remaining = refCount.decrementAndGet()
        if (remaining == 0) {
            dispose()
        } else if (remaining < 0) {
            refCount.set(0)
        }
    }

    fun markObsolete() {
        isObsolete.set(true)
    }

    val isObsoleteReader: Boolean
        get() = isObsolete.get()

    private fun dispose() {
        if (isDisposed.compareAndSet(false, true)) {
            if (mappedBuffer != null) {
                unmapBuffer(mappedBuffer)
            }
            try {
                channel.close()
            } catch (_: Exception) {}
            try {
                raf.close()
            } catch (_: Exception) {}
            if (isObsolete.get()) {
                try {
                    file.delete()
                } catch (_: Exception) {}
            }
        }
    }

    override fun close() {
        if (isClosed.compareAndSet(false, true)) {
            release()
        }
    }

    companion object {
        private const val BLOCK_READ_THRESHOLD = 256 * 1024
        private const val CHANNEL_WINDOW_BYTES = 64 * 1024
        private const val MAX_BLOOM_SECTION_BYTES = 64L * 1024L * 1024L

        private fun readChannelFully(channel: FileChannel, dst: ByteBuffer, startOffset: Long) {
            var pos = startOffset
            while (dst.hasRemaining()) {
                val n = channel.read(dst, pos)
                if (n < 0) {
                    throw IllegalStateException("Corrupt SSTable: Unexpected EOF at offset $pos")
                }
                pos += n
            }
        }

        private fun readBytesExact(channel: FileChannel, offset: Long, length: Int): ByteBuffer {
            val buf = ByteBuffer.allocate(length)
            readChannelFully(channel, buf, offset)
            buf.flip()
            return buf
        }

        /**
         * Detected once at class load time: `true` if explicit off-heap [MappedByteBuffer]
         * unmapping is accessible on the current JVM / Android runtime.
         */
        val isExplicitUnmapSupported: Boolean by lazy {
            try {
                val unsafeClass = Class.forName("sun.misc.Unsafe")
                unsafeClass.getDeclaredField("theUnsafe").apply { isAccessible = true }.get(null)
                unsafeClass.getMethod("invokeCleaner", ByteBuffer::class.java)
                true
            } catch (_: Throwable) {
                try {
                    val directBufferClass = Class.forName("sun.nio.ch.DirectBuffer")
                    directBufferClass.getMethod("cleaner")
                    true
                } catch (_: Throwable) {
                    false
                }
            }
        }

        /**
         * Safely unmaps a [MappedByteBuffer] off-heap across JVM and Android runtimes.
         */
        fun unmapBuffer(buffer: MappedByteBuffer?) {
            if (buffer == null) return
            try {
                val unsafeClass = Class.forName("sun.misc.Unsafe")
                val field = unsafeClass.getDeclaredField("theUnsafe")
                field.isAccessible = true
                val unsafe = field.get(null)
                val invokeCleanerMethod = unsafeClass.getMethod("invokeCleaner", ByteBuffer::class.java)
                invokeCleanerMethod.invoke(unsafe, buffer)
                return
            } catch (_: Throwable) {}

            try {
                val directBufferClass = Class.forName("sun.nio.ch.DirectBuffer")
                if (directBufferClass.isInstance(buffer)) {
                    val cleanerMethod = directBufferClass.getMethod("cleaner")
                    val cleaner = cleanerMethod.invoke(buffer)
                    if (cleaner != null) {
                        val cleanMethod = cleaner.javaClass.getMethod("clean")
                        cleanMethod.invoke(cleaner)
                    }
                }
            } catch (_: Throwable) {}
        }
    }
}
