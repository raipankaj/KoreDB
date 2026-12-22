package com.pankaj.koredb.sample

import kotlinx.serialization.Serializable

/**
 * Tabs exposed by the KoreDB 1.0 Showcase app.
 */
enum class FeatureTab(
    val label: String,
    val sourceFile: String,
    val headline: String,
    val description: String
) {
    DOCUMENTS(
        label = "Docs",
        sourceFile = "DocumentAndSearchDemo.kt",
        headline = "Document Collections, Indexes & BM25",
        description = "JSON & CBOR collections, multi-value & numeric range indexes, multi-index intersection, multi-key sorting, TTL, partial updates, and Okapi BM25 search."
    ),
    REPORTING(
        label = "Reports",
        sourceFile = "ReportingAndJoinsDemo.kt",
        headline = "Streaming Reports & Cross-Collection Joins",
        description = "Single-pass groupBy/having, countDistinct, stdDev, median, p95, topNPerGroupBy, time-series window functions, and hash/lookup joins."
    ),
    MVCC(
        label = "MVCC",
        sourceFile = "MvccTransactionDemo.kt",
        headline = "True Snapshot Isolation & CDC Sync",
        description = "Atomic transfers with transactionWithRetry, read-skew-proof point & range scans, AutoCloseable rollback safety, and CDC delta logs."
    ),
    VECTORS(
        label = "Vectors",
        sourceFile = "VectorAndHybridRagDemo.kt",
        headline = "Disk-Backed HNSW & Hybrid RRF Search",
        description = "DiskVectorStore off-heap mutable FP32 storage with byte-bounded LRU cache, metadata pre-filtering, Prefix-64 funneling, and BM25 + vector RRF."
    ),
    GRAPH_MEMORY(
        label = "Graph / AI",
        sourceFile = "GraphAndMemoryDemo.kt",
        headline = "Property Graph & 4-Layer Agent Memory",
        description = "Bidirectional graph traversals, Dijkstra, PageRank, Louvain clusters, Mermaid export, LZ4 L0 evidence, bi-temporal L1 facts, and Markdown mirror."
    ),
    ENGINE(
        label = "Engine",
        sourceFile = "EnterpriseAndInspectorDemo.kt",
        headline = "Durability, Crypto, Backups & Inspector",
        description = "Live LSM telemetry, BlockCache hit ratio, AES-256-GCM encryption, FileChannel IO fallback, backup/restore, integrity check, and live web inspector."
    )
}

@Serializable
data class Product(
    val id: String,
    val name: String,
    val category: String,
    val brand: String,
    val price: Double,
    val rating: Double,
    val tags: List<String> = emptyList(),
    val description: String = ""
)

@Serializable
data class Customer(
    val id: String,
    val name: String,
    val region: String,
    val tier: String
)

@Serializable
data class Order(
    val id: String,
    val customerId: String,
    val category: String,
    val amount: Double,
    val timestampMs: Long
)

@Serializable
data class BankAccount(
    val id: String,
    val holder: String,
    val balance: Double
)

@Serializable
data class Article(
    val id: String,
    val title: String,
    val body: String,
    val topic: String
)

data class DemoExecutionResult(
    val title: String,
    val durationMs: Long,
    val summary: String,
    val lines: List<String>
)
