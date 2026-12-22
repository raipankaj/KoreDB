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

import com.pankaj.koredb.db.KoreDatabase
import com.pankaj.koredb.fts.FtsIndex
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.Serializable
import org.junit.After
import org.junit.Assert.*
import org.junit.Before
import org.junit.Test
import java.io.File
import java.util.UUID

class AndroidHardeningUpgradesTest {

    private lateinit var testDir: File

    @Serializable
    data class Account(val id: String, val name: String, val balance: Double)

    @Serializable
    data class LargeDoc(val id: String, val payload: String)

    @Serializable
    data class Article(val id: String, val title: String, val body: String)

    @Serializable
    data class CatalogItem(
        val id: String,
        val category: String,
        val brand: String,
        val price: Double
    )

    @Serializable
    data class TemporalDoc(
        val id: String,
        val text: String,
        val validUntilMs: Long
    )

    @Before
    fun setUp() {
        testDir = File("build/tmp/test_hardening_${UUID.randomUUID()}").apply { mkdirs() }
    }

    @After
    fun tearDown() {
        testDir.deleteRecursively()
    }

    // ========================================================================
    // 1. DURABILITY POLICIES & FREE-SPACE GUARD
    // ========================================================================

    @Test
    fun testSyncAlwaysIncrementsWalSyncCountOnEveryWrite() = runBlocking {
        val db = KoreDatabase(
            testDir,
            enableCdc = false,
            durabilityPolicy = DurabilityPolicy.SyncAlways
        )
        try {
            assertEquals(0L, db.getMetrics().walSyncCount)

            val col = db.collection<Account>("accounts")
            val baseSyncs = db.getMetrics().walSyncCount
            col.insert("a1", Account("a1", "Alice", 10.0))
            assertEquals(baseSyncs + 1L, db.getMetrics().walSyncCount)

            db.engine.writeBatchDirect(listOf("raw:k1".toByteArray() to "v1".toByteArray()))
            assertEquals(baseSyncs + 2L, db.getMetrics().walSyncCount)

            db.transaction { tx ->
                tx.collection<Account>("accounts").insert("a2", Account("a2", "Bob", 20.0))
            }
            assertEquals(baseSyncs + 3L, db.getMetrics().walSyncCount)
        } finally {
            db.close()
        }
    }

    @Test
    fun testOsBufferedDefersWalSyncUntilFlushHardware() = runBlocking {
        val db = KoreDatabase(testDir, durabilityPolicy = DurabilityPolicy.OsBuffered)
        try {
            val col = db.collection<Account>("accounts")
            col.insert("a1", Account("a1", "Alice", 10.0))
            col.insert("a2", Account("a2", "Bob", 20.0))
            assertEquals(0L, db.getMetrics().walSyncCount)

            db.engine.flushHardware()
            assertEquals(1L, db.getMetrics().walSyncCount)
        } finally {
            db.close()
        }
    }

    @Test
    fun testPeriodicSyncFlushesDirtyWritesInBackground() = runBlocking {
        val db = KoreDatabase(testDir, durabilityPolicy = DurabilityPolicy.PeriodicSync(intervalMs = 40L))
        try {
            val col = db.collection<Account>("accounts")
            col.insert("a1", Account("a1", "Alice", 10.0))
            delay(180L)
            assertTrue("Expected PeriodicSync to flush dirty write", db.getMetrics().walSyncCount >= 1L)
        } finally {
            db.close()
        }
    }

    @Test(expected = IllegalArgumentException::class)
    fun testPeriodicSyncRejectsNonPositiveInterval() {
        DurabilityPolicy.PeriodicSync(intervalMs = 0L)
    }

    @Test
    fun testWriteBatchDirectEnforcesMinFreeSpaceGuard() {
        val db = KoreDatabase(testDir, minFreeSpaceBytes = Long.MAX_VALUE)
        try {
            assertThrows(DiskSpaceExhaustedException::class.java) {
                db.engine.writeBatchDirect(listOf("k".toByteArray() to "v".toByteArray()))
            }
        } finally {
            db.close(flushMemTable = false)
        }
    }

    // ========================================================================
    // 2. TRUE POINT-IN-TIME SNAPSHOT ISOLATION & BOUNDED MVCC GC
    // ========================================================================

    @Test
    fun testTrueSnapshotIsolationPreventsReadSkewAcrossTransactions() = runBlocking {
        val db = KoreDatabase(testDir)
        try {
            val accounts = db.collection<Account>("accounts")
            accounts.insert("Y", Account("Y", "OldY", 100.0))

            val tx1 = db.beginTransaction()
            val tx2 = db.beginTransaction()

            // Tx2 modifies Y and inserts Z and commits BEFORE Tx1 reads either key
            tx2.collection<Account>("accounts").insert("Y", Account("Y", "NewY", 250.0))
            tx2.collection<Account>("accounts").insert("Z", Account("Z", "NewZ", 300.0))
            tx2.commit()

            // First-ever reads inside Tx1 must still observe snapshot state prior to Tx2
            val seenY = tx1.collection<Account>("accounts").getById("Y")
            val seenZ = tx1.collection<Account>("accounts").getById("Z")

            assertEquals("OldY", seenY?.name)
            assertEquals(100.0, seenY?.balance ?: -1.0, 0.001)
            assertNull("Tx1 must not see Z inserted after Tx1 began", seenZ)

            tx1.commit()

            // After Tx1 finishes, latest state is visible and undo history is completely freed
            assertEquals("NewY", accounts.getById("Y")?.name)
            assertEquals("NewZ", accounts.getById("Z")?.name)
            assertEquals(0, db.mvccManager.activeTransactionCount())
            assertEquals(0L, db.mvccManager.undoHistoryBytes())
        } finally {
            db.close()
        }
    }

    @Test
    fun testTrueSnapshotIsolationShieldsAgainstExternalWrites() = runBlocking {
        val db = KoreDatabase(testDir)
        try {
            val accounts = db.collection<Account>("accounts")
            accounts.insert("Y", Account("Y", "Initial", 50.0))

            val tx1 = db.beginTransaction()

            // Non-transactional external write commits after tx1 starts
            accounts.insert("Y", Account("Y", "ExternalUpdate", 999.0))
            accounts.insert("W", Account("W", "ExternalInsert", 77.0))

            // Tx1 reads Y and W for the first time after external writes
            assertEquals("Initial", tx1.collection<Account>("accounts").getById("Y")?.name)
            assertNull(tx1.collection<Account>("accounts").getById("W"))

            tx1.rollback()

            assertEquals("ExternalUpdate", accounts.getById("Y")?.name)
            assertEquals("ExternalInsert", accounts.getById("W")?.name)
            assertEquals(0, db.mvccManager.activeTransactionCount())
            assertEquals(0L, db.mvccManager.undoHistoryBytes())
        } finally {
            db.close()
        }
    }

    @Test
    fun testAutoCloseableTransactionRollsBackWhenUncommitted() = runBlocking {
        val db = KoreDatabase(testDir)
        try {
            db.beginTransaction().use { tx ->
                tx.collection<Account>("accounts").insert("temp", Account("temp", "Ghost", 1.0))
            }
            assertNull(db.collection<Account>("accounts").getById("temp"))
            assertEquals(0, db.mvccManager.activeTransactionCount())
        } finally {
            db.close()
        }
    }

    @Test
    fun testTransactionWithRetrySucceedsUnderContention() = runBlocking {
        val db = KoreDatabase(testDir)
        try {
            val accounts = db.collection<Account>("accounts")
            accounts.insert("counter", Account("counter", "Shared", 0.0))

            val workers = 10
            val jobs = (1..workers).map {
                async(Dispatchers.Default) {
                    db.transactionWithRetry(maxRetries = 25) { tx ->
                        val col = tx.collection<Account>("accounts")
                        val cur = col.getById("counter")!!
                        col.insert("counter", cur.copy(balance = cur.balance + 1.0))
                    }
                }
            }
            jobs.awaitAll()

            assertEquals(workers.toDouble(), accounts.getById("counter")?.balance ?: -1.0, 0.001)
            assertEquals(0, db.mvccManager.activeTransactionCount())
        } finally {
            db.close()
        }
    }

    @Test
    fun testBinaryCollectionCacheInvalidatedAfterMvccCommit() = runBlocking {
        val db = KoreDatabase(testDir)
        try {
            val col = db.binaryCollection<Account>("bin_accounts")
            val specialId = "user:1%a"
            col.insert(specialId, Account(specialId, "Before", 10.0))
            assertEquals("Before", col.getById(specialId)?.name)

            db.transaction { tx ->
                tx.binaryCollection<Account>("bin_accounts")
                    .insert(specialId, Account(specialId, "After", 99.0))
            }

            val updated = col.getById(specialId)
            assertEquals("After", updated?.name)
            assertEquals(99.0, updated?.balance ?: -1.0, 0.001)
        } finally {
            db.close()
        }
    }

    @Test
    fun testKeyLastCommitPrunedAfterThreshold() = runBlocking {
        val db = KoreDatabase(testDir)
        try {
            val total = com.pankaj.koredb.engine.mvcc.MvccManager.KEY_COMMIT_PRUNE_THRESHOLD + 500
            val tx = db.beginTransaction()
            val col = tx.collection<Account>("bulk")
            for (i in 0 until total) {
                col.insert("k$i", Account("k$i", "n", i.toDouble()))
            }
            tx.commit()

            assertTrue(
                "Expected keyLastCommit to be pruned after commit, got ${db.mvccManager.trackedCommitKeysCount()}",
                db.mvccManager.trackedCommitKeysCount() <= com.pankaj.koredb.engine.mvcc.MvccManager.KEY_COMMIT_PRUNE_THRESHOLD
            )
            assertEquals(0L, db.mvccManager.undoHistoryBytes())
        } finally {
            db.close()
        }
    }

    // ========================================================================
    // 3. BYTE-BOUNDED DOCUMENT CACHE & TRIM MEMORY
    // ========================================================================

    @Test
    fun testDocumentCacheEnforcesByteBudget() = runBlocking {
        val maxCacheBytes = 10_000L
        val db = KoreDatabase(testDir, maxDocumentCacheBytes = maxCacheBytes)
        try {
            val col = db.collection<LargeDoc>("large_docs")
            val payload = "X".repeat(1_000)
            for (i in 1..25) {
                col.insert("d$i", LargeDoc("d$i", payload))
            }
            assertTrue(
                "Cache size ${col.cacheSizeBytes} exceeded budget $maxCacheBytes",
                col.cacheSizeBytes <= maxCacheBytes
            )
            assertTrue("Cache should hold fewer than all 25 large docs", col.cacheEntryCount < 25)
        } finally {
            db.close()
        }
    }

    @Test
    fun testTrimMemoryModerateAndAggressive() = runBlocking {
        val db = KoreDatabase(testDir, maxDocumentCacheBytes = 20_000L)
        try {
            val articles = db.collection<Article>("articles")
            articles.searchableFields({ it.title }, { it.body })

            val body = "kotlin android database lsm hnsw " + "a".repeat(200)
            for (i in 1..40) {
                articles.insert("art_$i", Article("art_$i", "Title $i", body))
            }
            db.engine.flushMemTableInternal()
            // Populate block cache and FTS cache
            articles.searchBM25("kotlin", limit = 5)
            assertTrue(articles.cacheSizeBytes > 0L)
            assertTrue(articles.ftsIndex.cachedTermCount > 0)
            assertNotNull(db.engine.getRaw("doc:articles:art_1".toByteArray(Charsets.UTF_8)))

            // Moderate trim halves doc cache budget and clears FTS posting cache
            db.trimMemory(aggressive = false)
            assertTrue(articles.cacheSizeBytes <= 10_000L)
            assertEquals(0, articles.ftsIndex.cachedTermCount)

            // Aggressive trim clears block cache, doc cache, and FTS posting cache
            articles.searchBM25("android", limit = 5)
            db.trimMemory(aggressive = true)
            assertEquals(0L, articles.cacheSizeBytes)
            assertEquals(0, articles.cacheEntryCount)
            assertEquals(0, articles.ftsIndex.cachedTermCount)
            assertEquals(0, db.engine.blockCache.entryCount)

            // Data and FTS remain fully queryable from disk
            assertEquals("Title 1", articles.getById("art_1")?.title)
            assertTrue(articles.searchBM25("kotlin", limit = 5).isNotEmpty())
        } finally {
            db.close()
        }
    }

    // ========================================================================
    // 4. LAZY, LRU-BOUNDED DISK-BACKED FTS INDEX
    // ========================================================================

    @Test
    fun testFtsIndexLazyHydrationColdRestartAndEviction() = runBlocking {
        val db1 = KoreDatabase(testDir)
        val articles1 = db1.collection<Article>("lazy_articles")
        articles1.searchableFields({ it.title }, { it.body })
        articles1.insert("a1", Article("a1", "Kotlin Coroutines", "structured concurrency flows"))
        articles1.insert("a2", Article("a2", "Android Jetpack", "compose navigation datastore"))
        articles1.insert("a3", Article("a3", "LSM Trees", "compaction bloom filter sstable"))
        db1.engine.flushMemTableInternal()
        db1.close()

        val db2 = KoreDatabase(testDir)
        try {
            val articles2 = db2.collection<Article>("lazy_articles")
            articles2.searchableFields({ it.title }, { it.body })

            // Before searching, zero term postings are loaded
            assertEquals(0, articles2.ftsIndex.cachedTermCount)

            // Trigger lazy hydration of metadata only
            articles2.ftsIndex.ensureHydrated()
            assertEquals(0, articles2.ftsIndex.cachedTermCount)

            // Searching loads ONLY the queried term posting list
            val hits = articles2.searchBM25("coroutines", limit = 5)
            assertEquals(1, hits.size)
            assertEquals("a1", hits[0].first.id)
            assertEquals(1, articles2.ftsIndex.cachedTermCount)

            // Update a1 after cold start: old term "coroutines" must not produce phantom hits
            articles2.insert("a1", Article("a1", "Rust Ownership", "borrow checker lifetimes"))
            assertTrue(articles2.searchBM25("coroutines", limit = 5).isEmpty())
            assertEquals("a1", articles2.searchBM25("ownership", limit = 5).firstOrNull()?.first?.id)

            // Delete a2 after cold start: "jetpack" must return empty
            articles2.delete("a2")
            assertTrue(articles2.searchBM25("jetpack", limit = 5).isEmpty())

            // Evict posting cache and verify search still reloads cleanly from disk
            articles2.ftsIndex.evictPostingCache()
            assertEquals(0, articles2.ftsIndex.cachedTermCount)
            assertEquals("a3", articles2.searchBM25("compaction", limit = 5).firstOrNull()?.first?.id)
        } finally {
            db2.close()
        }
    }

    @Test
    fun testFtsIndexRespectsMaxCachedTermsLruCap() = runBlocking {
        val db = KoreDatabase(testDir)
        try {
            val fts = FtsIndex("capped_fts", db.engine, maxCachedTerms = 5)
            val batch = mutableListOf<Pair<ByteArray, ByteArray>>()
            for (i in 1..20) {
                fts.indexDocument("d$i", "uniqueterm$i commonword", batch)
            }
            db.engine.writeBatchRaw(batch)

            assertTrue("Expected cached terms <= 5, got ${fts.cachedTermCount}", fts.cachedTermCount <= 5)

            // Evicted earlier term must still be found from disk accurately
            val early = fts.search("uniqueterm1", limit = 5)
            assertEquals(1, early.size)
            assertEquals("d1", early[0].first)
            assertTrue(fts.cachedTermCount <= 5)

            // Common word must still include ALL 20 documents despite LRU evictions
            val common = fts.search("commonword", limit = 25)
            assertEquals(20, common.size)
        } finally {
            db.close()
        }
    }

    // ========================================================================
    // 5. MULTI-INDEX INTERSECTION IN KOREQUERY
    // ========================================================================

    @Test
    fun testMultiIndexIntersectionWithEqualityInAndRange() = runBlocking {
        val db = KoreDatabase(testDir)
        try {
            val items = db.collection<CatalogItem>("catalog")
            items.createIndex("category") { it.category }
            items.createIndex("brand") { it.brand }
            items.createNumericIndex("price") { it.price }

            val batch = mapOf(
                "i1" to CatalogItem("i1", "electronics", "Sony", 120.0),
                "i2" to CatalogItem("i2", "electronics", "Sony", 250.0),
                "i3" to CatalogItem("i3", "electronics", "Apple", 150.0),
                "i4" to CatalogItem("i4", "electronics", "Bose", 180.0),
                "i5" to CatalogItem("i5", "clothing", "Sony", 140.0),
                "i6" to CatalogItem("i6", "electronics", "Sony", 190.0)
            )
            items.insertBatch(batch)

            // Equality + numeric range
            val eqAndRange = items.query()
                .whereEq("category", "electronics")
                .whereBetween("price", 100.0, 200.0)
                .execute()
            assertEquals(setOf("i1", "i3", "i4", "i6"), eqAndRange.map { it.id }.toSet())

            // Two equality indexes
            val twoEq = items.query()
                .whereEq("category", "electronics")
                .whereEq("brand", "Sony")
                .execute()
            assertEquals(setOf("i1", "i2", "i6"), twoEq.map { it.id }.toSet())

            // IN + numeric range
            val inAndRange = items.query()
                .whereIn("brand", listOf("Sony", "Bose"))
                .whereBetween("price", 130.0, 200.0)
                .execute()
            assertEquals(setOf("i4", "i5", "i6"), inAndRange.map { it.id }.toSet())

            // Update i1 so its old index entries become stale; intersection must reject it
            items.insert("i1", CatalogItem("i1", "electronics", "Sony", 500.0))
            val afterUpdate = items.query()
                .whereEq("category", "electronics")
                .whereEq("brand", "Sony")
                .whereBetween("price", 100.0, 200.0)
                .execute()
            assertEquals(setOf("i6"), afterUpdate.map { it.id }.toSet())
        } finally {
            db.close()
        }
    }

    // ========================================================================
    // 6. COMPACTION FILTER WIRING
    // ========================================================================

    @Test
    fun testCompactionFilterDropsExpiredEntriesOnCompact() = runBlocking {
        val db = KoreDatabase(testDir)
        try {
            val col = db.collection<TemporalDoc>("temporal_docs")
            val now = System.currentTimeMillis()
            val expiredTime = now - (120L * 24 * 3600 * 1000L) // 120 days ago
            val activeTime = now + (30L * 24 * 3600 * 1000L)

            col.insert("old", TemporalDoc("old", "expired fact", expiredTime))
            col.insert("fresh", TemporalDoc("fresh", "active fact", activeTime))
            db.engine.flushMemTableInternal()

            db.setCompactionFilter(BiTemporalCompactionFilter(retentionHorizonMs = 90L * 24 * 3600 * 1000L))
            db.compact()
            col.clearCache()

            assertNull("Expired entry should be physically purged during compaction", col.getById("old"))
            assertNotNull("Active entry should survive compaction", col.getById("fresh"))
            assertEquals("active fact", col.getById("fresh")?.text)
        } finally {
            db.close()
        }
    }
}
