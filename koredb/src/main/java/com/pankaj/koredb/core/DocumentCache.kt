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

package com.pankaj.koredb.core

/**
 * Thread-safe byte-weighted and entry-count-bounded LRU cache for deserialized documents.
 */
class DocumentCache<T>(
    val maxBytes: Long = DEFAULT_MAX_BYTES,
    val maxEntries: Int = DEFAULT_MAX_ENTRIES
) {
    private class CacheEntry<T>(
        val value: T,
        val estimatedBytes: Long
    )

    private val lock = Any()
    private val map = LinkedHashMap<String, CacheEntry<T>>(256, 0.75f, true)
    private var currentBytes: Long = 0L

    fun get(id: String): T? = synchronized(lock) {
        map[id]?.value
    }

    fun put(id: String, value: T, estimatedBytes: Int) {
        val weight = maxOf(1L, estimatedBytes.toLong())
        synchronized(lock) {
            if (maxBytes <= 0L || maxEntries <= 0 || weight > maxBytes) {
                val removed = map.remove(id)
                if (removed != null) {
                    currentBytes -= removed.estimatedBytes
                }
                return
            }

            val previous = map.put(id, CacheEntry(value, weight))
            if (previous != null) {
                currentBytes -= previous.estimatedBytes
            }
            currentBytes += weight
            evictToLocked(maxBytes, maxEntries)
        }
    }

    fun remove(id: String) = synchronized(lock) {
        val removed = map.remove(id)
        if (removed != null) {
            currentBytes -= removed.estimatedBytes
        }
    }

    fun clear() = synchronized(lock) {
        map.clear()
        currentBytes = 0L
    }

    /**
     * Trims the cache down to [fraction] (clamped to `0f..1f`) of its configured byte and entry budgets.
     */
    fun trimToFraction(fraction: Float) {
        val f = fraction.coerceIn(0f, 1f)
        if (f == 0f) {
            clear()
            return
        }
        val targetBytes = (maxBytes * f).toLong()
        val targetEntries = (maxEntries * f).toInt()
        synchronized(lock) {
            evictToLocked(targetBytes, targetEntries)
        }
    }

    private fun evictToLocked(targetBytes: Long, targetEntries: Int) {
        val iter = map.entries.iterator()
        while ((currentBytes > targetBytes || map.size > targetEntries) && iter.hasNext()) {
            val eldest = iter.next()
            currentBytes -= eldest.value.estimatedBytes
            iter.remove()
        }
        if (currentBytes < 0L) {
            currentBytes = 0L
        }
    }

    val size: Int
        get() = synchronized(lock) { map.size }

    val sizeBytes: Long
        get() = synchronized(lock) { currentBytes }

    companion object {
        const val DEFAULT_MAX_BYTES: Long = 8L * 1024L * 1024L // 8 MB
        const val DEFAULT_MAX_ENTRIES: Int = 16_384
    }
}
