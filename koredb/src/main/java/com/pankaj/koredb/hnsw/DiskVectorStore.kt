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

package com.pankaj.koredb.hnsw

import java.io.Closeable
import java.io.File
import java.io.RandomAccessFile
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.channels.FileChannel
import java.util.concurrent.atomic.AtomicInteger

/**
 * Reflection-free, disk-backed mutable vector store using positional [FileChannel] (`pread`/`pwrite`)
 * with a byte-weighted LRU cache.
 *
 * Keeps raw FP32 vectors out of JVM/ART heap so large mutable HNSW indexes (100K+ vectors)
 * fit comfortably inside strict mobile RAM budgets. Supports prefix-only reads (`getPrefix`)
 * for upper-layer HNSW routing without reading full vectors from disk.
 */
class DiskVectorStore(
    val file: File,
    initialDimensions: Int = 0,
    val maxCacheBytes: Long = DEFAULT_CACHE_BYTES
) : Closeable {

    private val raf: RandomAccessFile
    private val channel: FileChannel
    private val writeLock = Any()
    private val cacheLock = Any()
    private val nextSlot = AtomicInteger(0)

    @Volatile
    var dimensions: Int = initialDimensions
        private set

    private val lruCache = LinkedHashMap<Int, FloatArray>(256, 0.75f, true)
    private var currentCacheBytes: Long = 0L

    init {
        file.parentFile?.mkdirs()
        raf = RandomAccessFile(file, "rw")
        channel = raf.channel
        if (channel.size() >= HEADER_SIZE.toLong()) {
            val hdr = ByteBuffer.allocate(HEADER_SIZE).order(ByteOrder.LITTLE_ENDIAN)
            readFully(hdr, 0L)
            hdr.flip()
            val magic = hdr.int
            val version = hdr.int
            val storedDims = hdr.int
            if (magic == MAGIC && version == VERSION && storedDims > 0) {
                dimensions = storedDims
                val bodyBytes = channel.size() - HEADER_SIZE.toLong()
                val slotSize = storedDims.toLong() * 4L
                if (slotSize > 0L && bodyBytes >= 0L) {
                    nextSlot.set((bodyBytes / slotSize).toInt())
                }
            } else {
                // Reset unrecognized/corrupt file header cleanly
                channel.truncate(0L)
                if (dimensions > 0) {
                    writeHeaderLocked(dimensions)
                }
            }
        } else if (dimensions > 0) {
            writeHeaderLocked(dimensions)
        }
    }

    private fun writeHeaderLocked(dims: Int) {
        val hdr = ByteBuffer.allocate(HEADER_SIZE).order(ByteOrder.LITTLE_ENDIAN)
        hdr.putInt(MAGIC)
        hdr.putInt(VERSION)
        hdr.putInt(dims)
        hdr.flip()
        var pos = 0L
        while (hdr.hasRemaining()) {
            pos += channel.write(hdr, pos)
        }
    }

    private fun slotOffset(slot: Int): Long =
        HEADER_SIZE.toLong() + slot.toLong() * dimensions.toLong() * 4L

    /**
     * Appends [vector] to disk and returns its assigned integer slot.
     */
    fun put(vector: FloatArray): Int {
        require(vector.isNotEmpty()) { "Vector cannot be empty" }
        val slot: Int
        synchronized(writeLock) {
            if (dimensions <= 0) {
                dimensions = vector.size
                writeHeaderLocked(dimensions)
            } else {
                require(vector.size == dimensions) {
                    "Vector dimension mismatch: expected $dimensions, got ${vector.size}"
                }
            }
            slot = nextSlot.getAndIncrement()
            val buf = ByteBuffer.allocate(vector.size * 4).order(ByteOrder.LITTLE_ENDIAN)
            buf.asFloatBuffer().put(vector)
            var pos = slotOffset(slot)
            while (buf.hasRemaining()) {
                pos += channel.write(buf, pos)
            }
        }
        cachePut(slot, vector)
        return slot
    }

    /**
     * Reads the full FP32 vector at [slot], serving from the bounded LRU cache when hot.
     */
    fun get(slot: Int): FloatArray {
        synchronized(cacheLock) {
            val cached = lruCache[slot]
            if (cached != null) return cached
        }
        val dims = dimensions
        if (dims <= 0 || slot < 0) return FloatArray(0)
        val byteLen = dims * 4
        val buf = ByteBuffer.allocate(byteLen).order(ByteOrder.LITTLE_ENDIAN)
        readFully(buf, slotOffset(slot))
        buf.flip()
        val vec = FloatArray(dims)
        buf.asFloatBuffer().get(vec)
        cachePut(slot, vec)
        return vec
    }

    /**
     * Reads only the first [prefixDims] floats of the vector at [slot].
     * Serves from cache if the full vector is already cached; otherwise issues a minimal positional read.
     */
    fun getPrefix(slot: Int, prefixDims: Int): FloatArray {
        synchronized(cacheLock) {
            val cached = lruCache[slot]
            if (cached != null) return cached
        }
        val dims = dimensions
        if (dims <= 0 || slot < 0) return FloatArray(0)
        val count = minOf(prefixDims, dims)
        val buf = ByteBuffer.allocate(count * 4).order(ByteOrder.LITTLE_ENDIAN)
        readFully(buf, slotOffset(slot))
        buf.flip()
        val prefix = FloatArray(count)
        buf.asFloatBuffer().get(prefix)
        return prefix
    }

    private fun cachePut(slot: Int, vector: FloatArray) {
        val weight = vector.size.toLong() * 4L + 32L
        synchronized(cacheLock) {
            if (maxCacheBytes <= 0L || weight > maxCacheBytes) return
            val prev = lruCache.put(slot, vector)
            if (prev != null) {
                currentCacheBytes -= prev.size.toLong() * 4L + 32L
            }
            currentCacheBytes += weight
            evictToLocked(maxCacheBytes)
        }
    }

    private fun evictToLocked(targetBytes: Long) {
        val iter = lruCache.entries.iterator()
        while (currentCacheBytes > targetBytes && iter.hasNext()) {
            val eldest = iter.next()
            currentCacheBytes -= eldest.value.size.toLong() * 4L + 32L
            iter.remove()
        }
        if (currentCacheBytes < 0L) currentCacheBytes = 0L
    }

    fun clearCache() = synchronized(cacheLock) {
        lruCache.clear()
        currentCacheBytes = 0L
    }

    fun trimCache(fraction: Float) {
        val f = fraction.coerceIn(0f, 1f)
        if (f == 0f) {
            clearCache()
            return
        }
        val target = (maxCacheBytes * f).toLong()
        synchronized(cacheLock) {
            evictToLocked(target)
        }
    }

    val cacheSizeBytes: Long
        get() = synchronized(cacheLock) { currentCacheBytes }

    val vectorCount: Int
        get() = nextSlot.get()

    private fun readFully(dst: ByteBuffer, startOffset: Long) {
        var pos = startOffset
        while (dst.hasRemaining()) {
            val n = channel.read(dst, pos)
            if (n < 0) {
                throw IllegalStateException("Unexpected EOF reading DiskVectorStore at offset $pos in ${file.name}")
            }
            pos += n
        }
    }

    override fun close() {
        clearCache()
        try { channel.close() } catch (_: Exception) {}
        try { raf.close() } catch (_: Exception) {}
    }

    companion object {
        const val MAGIC = 0x4B564543 // "KVEC"
        const val VERSION = 1
        const val HEADER_SIZE = 12
        const val DEFAULT_CACHE_BYTES: Long = 8L * 1024L * 1024L // 8 MB
    }
}
