package com.pankaj.koredb.sample

import com.pankaj.koredb.db.KoreDatabase
import com.pankaj.koredb.hnsw.DistanceMetric
import com.pankaj.koredb.hnsw.eq
import kotlin.math.sqrt

/**
 * Showcases Pillar 2: Disk-backed mutable HNSW vector collection (`DiskVectorStore`),
 * metadata pre-filtering, Prefix-64 coarse-to-fine funnel search, and BM25 + vector RRF hybrid search.
 */
object VectorAndHybridRagDemo {

    private const val DIMS = 64

    suspend fun run(db: KoreDatabase): DemoExecutionResult {
        val start = System.currentTimeMillis()
        val articles = db.collection<Article>("showcase_articles").apply {
            searchableFields({ it.title }, { it.body }, { it.topic })
        }

        val vecs = db.vectorCollection("showcase_vectors") {
            dimensions = DIMS
            metric = DistanceMetric.COSINE
            diskBacked = true
            vectorCacheBytes = 64L * 1024L // Tight 64 KB LRU budget
            maxConnections = 16
            efConstruction = 100
            efSearch = 40
        }

        val docs = listOf(
            Article("art_1", "On-Device RAG on Android", "Local vector embeddings with HNSW and BM25", "ai") to topicVector(0),
            Article("art_2", "Kotlin Coroutines Flow", "Reactive streams and structured concurrency", "android") to topicVector(1),
            Article("art_3", "LSM-Tree Storage Internals", "WAL, MemTable, SSTables, Bloom filters and compaction", "database") to topicVector(2),
            Article("art_4", "Quantized Neural Search", "Scalar and binary quantization cut mobile RAM usage", "ai") to topicVector(0, jitter = 0.12f),
            Article("art_5", "Bi-Temporal Graph Memory", "Tracking fact validity and superseding contradictions", "ai") to topicVector(0, jitter = 0.22f)
        )

        for ((article, vec) in docs) {
            articles.insert(article.id, article)
            vecs.insert(article.id, vec, metadata = mapOf("topic" to article.topic))
        }
        vecs.waitForIndexing()

        val queryVec = topicVector(0, jitter = 0.05f)

        // 1. Metadata-filtered HNSW search
        val aiOnly = vecs.search(queryVec, limit = 3) {
            where("topic", eq("ai"))
        }

        // 2. Prefix-truncated coarse-to-fine funnel search
        val funnel = vecs.searchPrefixFunnel(queryVec, limit = 3, coarseDims = 16, oversampleFactor = 3)

        // 3. Hybrid BM25 + Vector search via GraphVectorBridge (RRF)
        val bridge = db.graphVectorBridge(vecs)
        val hybrid = bridge.searchHybrid(
            collection = articles,
            queryText = "vector HNSW memory",
            queryVector = queryVec,
            limit = 3
        )

        val elapsed = System.currentTimeMillis() - start
        val lines = buildList {
            add("Disk-backed HNSW cache: ${vecs.diskVectorCacheBytes} B / 65536 B cap")
            add("Filtered HNSW (topic == 'ai'):")
            aiOnly.forEach { (id, score) -> add("  • $id (sim=${"%.3f".format(score)})") }
            add("Prefix funnel (16 -> 64 dims):")
            funnel.forEach { (id, score) -> add("  • $id (sim=${"%.3f".format(score)})") }
            add("Hybrid BM25 + Vector (RRF):")
            hybrid.forEach { (art, score) -> add("  • ${art.title} (rrf=${"%.4f".format(score)})") }
        }
        return DemoExecutionResult(
            title = "Disk-Backed Vectors & Hybrid RRF",
            durationMs = elapsed,
            summary = "Indexed ${docs.size} vectors off-heap (64-dim) and ran filtered, funnel & hybrid RRF search.",
            lines = lines
        )
    }

    private fun topicVector(bucket: Int, jitter: Float = 0f): FloatArray {
        val v = FloatArray(DIMS) { idx ->
            when {
                idx / 16 == bucket -> 1.0f + (if (idx % 2 == 0) jitter else -jitter)
                else -> 0.05f * ((idx % 3) - 1)
            }
        }
        var normSq = 0f
        for (x in v) normSq += x * x
        val norm = sqrt(normSq)
        if (norm > 1e-6f) {
            for (i in v.indices) v[i] /= norm
        }
        return v
    }
}
