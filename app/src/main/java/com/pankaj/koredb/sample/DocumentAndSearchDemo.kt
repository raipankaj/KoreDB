package com.pankaj.koredb.sample

import com.pankaj.koredb.core.KoreCollection
import com.pankaj.koredb.db.KoreDatabase

/**
 * Showcases Pillar 1: Document Collections (JSON & CBOR), Secondary / Multi-Value / Numeric Range
 * indexes, multi-index intersection, multi-key sorting, TTL expiration, partial updates, and BM25 FTS.
 */
object DocumentAndSearchDemo {

    const val COLLECTION_NAME = "showcase_products"
    private const val BINARY_COLLECTION_NAME = "showcase_products_cbor"

    fun products(db: KoreDatabase): KoreCollection<Product> {
        return db.collection<Product>(COLLECTION_NAME).apply {
            createIndex("category") { it.category }
            createIndex("brand") { it.brand }
            createMultiValueIndex("tags") { it.tags }
            createNumericIndex("price") { it.price }
            registerProperty("rating") { it.rating.toString() }
            searchableFields({ it.name }, { it.brand }, { it.category }, { it.description })
        }
    }

    suspend fun run(db: KoreDatabase): DemoExecutionResult {
        val start = System.currentTimeMillis()
        val col = products(db)
        val cborCol = db.binaryCollection<Product>(BINARY_COLLECTION_NAME)

        val catalog = mapOf(
            "p1" to Product("p1", "WH-1000XM5 Headphones", "audio", "Sony", 349.0, 4.9, listOf("wireless", "anc"), "Flagship noise cancelling wireless headphones"),
            "p2" to Product("p2", "Studio Buds Pro", "audio", "Beats", 169.0, 4.5, listOf("wireless", "compact"), "True wireless earbuds with spatial audio"),
            "p3" to Product("p3", "Echo Dot Speaker", "audio", "Amazon", 49.0, 4.4, listOf("smart", "home"), "Compact smart speaker for voice assistants"),
            "p4" to Product("p4", "QuietComfort Ultra", "audio", "Bose", 399.0, 4.8, listOf("wireless", "anc"), "Premium acoustic noise cancelling headset"),
            "p5" to Product("p5", "Mechanical Keyboard Pro", "peripherals", "Keychron", 129.0, 4.8, listOf("wireless", "tactile"), "Low-profile aluminum mechanical keyboard"),
            "p6" to Product("p6", "MX Master 3S Mouse", "peripherals", "Logitech", 99.0, 4.9, listOf("wireless", "ergo"), "Silent ergonomic productivity mouse"),
            "p7" to Product("p7", "4K USB-C Monitor", "displays", "LG", 449.0, 4.7, listOf("uhd", "usb-c"), "27-inch IPS display with color accuracy")
        )

        col.insertBatch(catalog)
        cborCol.insertBatch(catalog)

        // TTL example: temporary flash sale record
        col.insert(
            id = "p_flash",
            document = Product("p_flash", "Flash Cable", "accessories", "Anker", 9.99, 4.6, listOf("sale"), "Limited time deal"),
            ttlSeconds = 300
        )

        // Partial update without replacing the whole document
        val discounted = col.updateFields("p4") { it.copy(price = 329.0) }

        // Multi-index intersection: category == "audio" AND price in [100, 360]
        val filtered = col.query()
            .whereEq("category", "audio")
            .whereBetween("price", 100.0, 360.0)
            .sortByValue(descending = true) { it.rating }
            .thenByValue { it.price }
            .execute()

        // Multi-value tag lookup
        val ancItems = col.getByIndex("tags", "anc")

        // Okapi BM25 keyword search
        val bm25 = col.searchBM25("wireless noise cancelling", limit = 3)

        val elapsed = System.currentTimeMillis() - start
        val lines = buildList {
            add("JSON docs: ${col.count()} | CBOR docs: ${cborCol.count()}")
            add("Doc cache: ${col.cacheEntryCount} entries (${col.cacheSizeBytes} B)")
            add("Partial update p4 -> $${discounted?.price}")
            add("Multi-index (audio & $100-$360, rating desc):")
            filtered.forEach { add("  • ${it.name} — $${it.price} (★${it.rating})") }
            add("Multi-value tag 'anc': ${ancItems.joinToString { it.brand }}")
            add("BM25 'wireless noise cancelling':")
            bm25.forEach { (doc, score) -> add("  • ${doc.name} (score=${"%.2f".format(score)})") }
        }
        return DemoExecutionResult(
            title = "Documents, Indexes & BM25",
            durationMs = elapsed,
            summary = "Inserted ${catalog.size} JSON + CBOR docs, intersected 2 indexes, updated p4 & ran BM25.",
            lines = lines
        )
    }

    fun searchProducts(db: KoreDatabase, query: String): List<Pair<Product, Float>> {
        val trimmed = query.trim()
        if (trimmed.isEmpty()) return emptyList()
        return products(db).searchBM25(trimmed, limit = 10)
    }
}
