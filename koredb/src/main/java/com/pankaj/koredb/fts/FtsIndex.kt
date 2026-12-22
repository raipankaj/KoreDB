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

package com.pankaj.koredb.fts

import com.pankaj.koredb.engine.KoreDB
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.LinkedHashMap
import java.util.PriorityQueue
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

/**
 * High-performance, embedded full-text inverted index with Okapi BM25 scoring.
 *
 * Features & Optimizations:
 * - Lazy cold-start hydration: loads only lightweight document length metadata on open.
 * - LRU-bounded in-memory posting list cache with on-demand LSM disk seeking.
 * - Persisted per-document term sets (`ftsterms:`) for clean stale-term purging after cold restarts.
 * - Top-K queries evaluated via bounded Min-Heap in O(M log K) without full result set sorting.
 * - Explicit [evictPostingCache] hook for Android memory trim callbacks.
 *
 * @param collectionName The name of the parent collection.
 * @param db The underlying storage engine for persistence.
 * @param scorer The BM25 scoring parameter configuration.
 * @param maxCachedTerms Maximum number of term posting lists retained in RAM.
 */
class FtsIndex(
    val collectionName: String,
    private val db: KoreDB,
    private val scorer: BM25Scorer = BM25Scorer(),
    private val maxCachedTerms: Int = DEFAULT_MAX_CACHED_TERMS
) {

    private val postingCacheLock = Any()

    // Term -> Map<DocId, TermFrequency>, bounded by maxCachedTerms using LRU eviction
    private val postingCache = object : LinkedHashMap<String, ConcurrentHashMap<String, Int>>(256, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, ConcurrentHashMap<String, Int>>): Boolean {
            if (size > maxCachedTerms) {
                hasColdDiskPostings = true
                return true
            }
            return false
        }
    }

    // DocId -> TotalTokenCount
    private val docLengths = ConcurrentHashMap<String, Int>()

    // DocId -> Set<Term> for fast hot-path update tracking
    private val docTerms = ConcurrentHashMap<String, MutableSet<String>>()

    // Global corpus statistics
    private val totalTokens = AtomicLong(0)
    private val docCount = AtomicLong(0)

    private val isHydrated = AtomicBoolean(false)

    // True when disk may hold posting entries not currently resident in postingCache
    @Volatile
    private var hasColdDiskPostings = false

    private val ftsPrefix = "fts:$collectionName:".toByteArray(Charsets.UTF_8)
    private val ftsLenPrefix = "ftslen:$collectionName:".toByteArray(Charsets.UTF_8)
    private val ftsTermsPrefix = "ftsterms:$collectionName:".toByteArray(Charsets.UTF_8)

    /**
     * Number of term posting lists currently cached in memory.
     */
    val cachedTermCount: Int
        get() = synchronized(postingCacheLock) { postingCache.size }

    /**
     * Ensures lightweight corpus statistics and document lengths are hydrated from disk storage.
     * Inverted term posting lists are NOT loaded eagerly on cold start; they are fetched lazily on search.
     */
    fun ensureHydrated() {
        if (isHydrated.get()) return
        synchronized(this) {
            if (isHydrated.get()) return
            try {
                val lenEntries = db.getByPrefixWithKeysRaw(ftsLenPrefix)
                for ((k, v) in lenEntries) {
                    if (v.size >= 4) {
                        val escapedDocId = String(k.copyOfRange(ftsLenPrefix.size, k.size), Charsets.UTF_8)
                        val docId = unescape(escapedDocId)
                        val length = ByteBuffer.wrap(v).order(ByteOrder.LITTLE_ENDIAN).getInt()
                        docLengths[docId] = length
                        totalTokens.addAndGet(length.toLong())
                        docCount.incrementAndGet()
                    }
                }
                if (docCount.get() > 0L) {
                    hasColdDiskPostings = true
                }
            } catch (_: Exception) {
                // Ignore empty or uninitialized collections
            } finally {
                isHydrated.set(true)
            }
        }
    }

    private fun loadPersistedTerms(docId: String): Set<String> {
        val raw = db.getRaw(makeTermsKey(docId)) ?: return emptySet()
        if (raw.isEmpty()) return emptySet()
        val text = String(raw, Charsets.UTF_8)
        if (text.isEmpty()) return emptySet()
        return text.split('\n').filterTo(HashSet()) { it.isNotEmpty() }
    }

    /**
     * Indexes text for a given document.
     *
     * @param docId The unique document identifier.
     * @param text The concatenated text from searchable fields.
     * @param batch Optional list to collect LSM key-value pairs for atomic disk write.
     */
    fun indexDocument(
        docId: String,
        text: String,
        batch: MutableList<Pair<ByteArray, ByteArray>>? = null
    ) {
        ensureHydrated()
        val (frequencies, length) = KoreTokenizer.tokenize(text)

        val hadExistingLength = docLengths.containsKey(docId)

        // 1. Purge previous terms if updating existing document
        val newTermSet = ConcurrentHashMap.newKeySet<String>().apply { addAll(frequencies.keys) }
        val inMemoryOldTerms = docTerms.put(docId, newTermSet)
        val oldTerms: Set<String>? = inMemoryOldTerms ?: if (hadExistingLength) {
            loadPersistedTerms(docId).takeIf { it.isNotEmpty() }
        } else {
            null
        }

        if (oldTerms != null) {
            synchronized(postingCacheLock) {
                for (oldTerm in oldTerms) {
                    if (!frequencies.containsKey(oldTerm)) {
                        postingCache[oldTerm]?.remove(docId)
                        if (batch != null) {
                            batch.add(makePostingKey(oldTerm, docId) to KoreDB.TOMBSTONE)
                        }
                    }
                }
            }
        }

        val oldLength = docLengths.put(docId, length)
        if (oldLength != null) {
            totalTokens.addAndGet((length - oldLength).toLong())
        } else {
            totalTokens.addAndGet(length.toLong())
            docCount.incrementAndGet()
        }

        // 2. Persist document length & term set to LSM batch
        if (batch != null) {
            val lenBytes = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(length).array()
            batch.add(makeLenKey(docId) to lenBytes)

            val termsBytes = frequencies.keys.joinToString("\n").toByteArray(Charsets.UTF_8)
            batch.add(makeTermsKey(docId) to termsBytes)
        }

        // 3. Update Inverted Postings in bounded RAM cache & LSM batch
        synchronized(postingCacheLock) {
            for ((term, freq) in frequencies) {
                val cachedMap = postingCache[term]
                if (cachedMap != null) {
                    cachedMap[docId] = freq
                } else if (!hasColdDiskPostings || batch == null) {
                    val map = ConcurrentHashMap<String, Int>()
                    map[docId] = freq
                    postingCache[term] = map
                }
                // When hasColdDiskPostings && batch != null and term is uncached, leave uncached
                // so the next search() loads the full posting list from disk including this write.

                if (batch != null) {
                    val freqBytes = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(freq).array()
                    batch.add(makePostingKey(term, docId) to freqBytes)
                }
            }
        }
    }

    /**
     * Executes a BM25 full-text keyword query using bounded Min-Heap top-K selection.
     * Supports on-demand disk seeking for terms not currently present in the LRU postings cache.
     *
     * @param query Raw search query string.
     * @param limit Maximum number of top-matching results to return.
     * @return A list of (docId, bm25Score) pairs sorted by score descending.
     */
    fun search(query: String, limit: Int = 10): List<Pair<String, Float>> {
        ensureHydrated()
        val queryTerms = KoreTokenizer.tokenizeQuery(query)
        if (queryTerms.isEmpty()) return emptyList()

        val nDocs = maxOf(1L, docCount.get())
        val avgDl = if (nDocs > 0) totalTokens.get().toFloat() / nDocs else 1f

        // Document ID -> Accumulated BM25 Score
        val scoreAccumulator = HashMap<String, Float>()

        for (term in queryTerms) {
            var docMap = synchronized(postingCacheLock) { postingCache[term] }
            if (docMap == null) {
                // Seek term posting list on-demand from disk LSM tree (outside cache lock)
                val termPrefix = "fts:$collectionName:$term:".toByteArray(Charsets.UTF_8)
                val entries = db.getByPrefixWithKeysRaw(termPrefix)
                if (entries.isNotEmpty()) {
                    val map = ConcurrentHashMap<String, Int>()
                    for ((k, v) in entries) {
                        if (v.size >= 4) {
                            val escapedDocId = String(k.copyOfRange(termPrefix.size, k.size), Charsets.UTF_8)
                            val docId = unescape(escapedDocId)
                            val freq = ByteBuffer.wrap(v).order(ByteOrder.LITTLE_ENDIAN).getInt()
                            map[docId] = freq
                        }
                    }
                    docMap = synchronized(postingCacheLock) {
                        postingCache[term] ?: map.also { postingCache[term] = it }
                    }
                }
            }
            if (docMap == null || docMap.isEmpty()) continue

            val idf = scorer.calculateIDF(nDocs, docMap.size.toLong())

            for ((docId, freq) in docMap) {
                var dLen = docLengths[docId]
                if (dLen == null) {
                    val rawLenBytes = db.getRaw(makeLenKey(docId))
                    if (rawLenBytes != null && rawLenBytes.size >= 4) {
                        dLen = ByteBuffer.wrap(rawLenBytes).order(ByteOrder.LITTLE_ENDIAN).getInt()
                        docLengths[docId] = dLen
                    } else {
                        dLen = avgDl.toInt()
                    }
                }
                val termScore = scorer.scoreTerm(idf, freq, dLen, avgDl)
                scoreAccumulator[docId] = (scoreAccumulator[docId] ?: 0f) + termScore
            }
        }

        if (scoreAccumulator.isEmpty()) return emptyList()

        // Bounded Min-Heap: O(M log K) top-K selection
        val minHeap = PriorityQueue<Pair<String, Float>>(limit + 1, compareBy { it.second })
        for (entry in scoreAccumulator) {
            minHeap.offer(entry.key to entry.value)
            if (minHeap.size > limit) {
                minHeap.poll()
            }
        }

        val results = ArrayList<Pair<String, Float>>(minHeap.size)
        while (minHeap.isNotEmpty()) {
            results.add(minHeap.poll()!!)
        }
        results.reverse() // Descending order
        return results
    }

    /**
     * Removes a document from the full-text index.
     */
    fun removeDocument(docId: String, batch: MutableList<Pair<ByteArray, ByteArray>>? = null) {
        ensureHydrated()
        val hadExistingLength = docLengths.containsKey(docId)
        val inMemoryOldTerms = docTerms.remove(docId)
        val oldTerms: Set<String>? = inMemoryOldTerms ?: if (hadExistingLength) {
            loadPersistedTerms(docId).takeIf { it.isNotEmpty() }
        } else {
            null
        }

        if (oldTerms != null) {
            synchronized(postingCacheLock) {
                for (term in oldTerms) {
                    postingCache[term]?.remove(docId)
                    if (batch != null) {
                        batch.add(makePostingKey(term, docId) to KoreDB.TOMBSTONE)
                    }
                }
            }
        }

        val oldLength = docLengths.remove(docId) ?: return
        totalTokens.addAndGet(-oldLength.toLong())
        docCount.decrementAndGet()

        if (batch != null) {
            batch.add(makeLenKey(docId) to KoreDB.TOMBSTONE)
            batch.add(makeTermsKey(docId) to KoreDB.TOMBSTONE)
        }
    }

    /**
     * Evicts all cached inverted posting lists and per-document term sets from RAM
     * while preserving lightweight corpus statistics. Subsequent searches reload terms from disk.
     */
    fun evictPostingCache() {
        synchronized(postingCacheLock) {
            postingCache.clear()
            hasColdDiskPostings = true
        }
        docTerms.clear()
    }

    /**
     * Clears all in-memory inverted postings and corpus statistics.
     */
    fun clear() {
        synchronized(postingCacheLock) {
            postingCache.clear()
            hasColdDiskPostings = false
        }
        docLengths.clear()
        docTerms.clear()
        totalTokens.set(0)
        docCount.set(0)
    }

    private fun escape(value: String): String = value.replace("%", "%25").replace(":", "%3A")
    private fun unescape(value: String): String = value.replace("%3A", ":").replace("%25", "%")

    private fun makePostingKey(term: String, docId: String): ByteArray {
        val termBytes = term.toByteArray(Charsets.UTF_8)
        val docIdBytes = escape(docId).toByteArray(Charsets.UTF_8)
        val key = ByteArray(ftsPrefix.size + termBytes.size + 1 + docIdBytes.size)
        System.arraycopy(ftsPrefix, 0, key, 0, ftsPrefix.size)
        var pos = ftsPrefix.size
        System.arraycopy(termBytes, 0, key, pos, termBytes.size)
        pos += termBytes.size
        key[pos++] = ':'.code.toByte()
        System.arraycopy(docIdBytes, 0, key, pos, docIdBytes.size)
        return key
    }

    private fun makeLenKey(docId: String): ByteArray {
        val idBytes = escape(docId).toByteArray(Charsets.UTF_8)
        val key = ByteArray(ftsLenPrefix.size + idBytes.size)
        System.arraycopy(ftsLenPrefix, 0, key, 0, ftsLenPrefix.size)
        System.arraycopy(idBytes, 0, key, ftsLenPrefix.size, idBytes.size)
        return key
    }

    private fun makeTermsKey(docId: String): ByteArray {
        val idBytes = escape(docId).toByteArray(Charsets.UTF_8)
        val key = ByteArray(ftsTermsPrefix.size + idBytes.size)
        System.arraycopy(ftsTermsPrefix, 0, key, 0, ftsTermsPrefix.size)
        System.arraycopy(idBytes, 0, key, ftsTermsPrefix.size, idBytes.size)
        return key
    }

    companion object {
        const val DEFAULT_MAX_CACHED_TERMS: Int = 4096
    }
}
