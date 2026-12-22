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
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.Serializable
import org.junit.After
import org.junit.Assert.*
import org.junit.Before
import org.junit.Test
import java.io.File
import java.util.Random
import java.util.UUID

class MvccRangeAndDiskVectorTest {

    private lateinit var testDir: File

    @Serializable
    data class Item(val id: String, val title: String, val body: String, val price: Double)

    @Before
    fun setUp() {
        testDir = File("build/tmp/test_mvcc_diskvec_${UUID.randomUUID()}").apply { mkdirs() }
    }

    @After
    fun tearDown() {
        testDir.deleteRecursively()
    }

    @Test
    fun testSnapshotIsolatedRangePrefixAllCountAndQuery() = runBlocking {
        val db = KoreDatabase(testDir)
        try {
            val items = db.collection<Item>("items")
            items.insert("a1", Item("a1", "One", "alpha", 10.0))
            items.insert("a2", Item("a2", "Two", "beta", 20.0))
            items.insert("b1", Item("b1", "Three", "gamma", 30.0))

            val tx1 = db.beginTransaction()
            val tx2 = db.beginTransaction()

            // Tx2 inserts, updates, and deletes inside the range AFTER Tx1 began
            val c2 = tx2.collection<Item>("items")
            c2.insert("a1", Item("a1", "One_MODIFIED", "alpha", 999.0))
            c2.insert("a3", Item("a3", "InsertedAfterTx1", "delta", 40.0))
            c2.delete("a2")
            tx2.commit()

            // Tx1 must observe exact pre-Tx2 snapshot on all scan APIs
            val c1 = tx1.collection<Item>("items")
            assertEquals(listOf("a1", "a2"), c1.getByIdPrefix("a").map { it.id })
            assertEquals("One", c1.getByIdPrefix("a").first().title)
            assertEquals(listOf("a2", "b1"), c1.getByIdRange("a2", "c").map { it.id })
            assertEquals(3, c1.count())
            assertEquals(setOf("a1", "a2", "b1"), c1.getAll().map { it.id }.toSet())
            assertEquals(listOf("a2", "b1"), c1.query { it.price >= 20.0 }.map { it.id })

            // Overlay Tx1's own uncommitted write and delete inside the same snapshot scan
            c1.insert("a4", Item("a4", "Tx1Local", "local", 50.0))
            c1.delete("b1")
            assertEquals(setOf("a1", "a2", "a4"), c1.getAll().map { it.id }.toSet())
            assertEquals(3, c1.count())

            tx1.rollback()

            // Outside transaction sees Tx2's committed state
            assertEquals(setOf("a1", "a3", "b1"), items.getAll().map { it.id }.toSet())
            assertEquals("One_MODIFIED", items.getById("a1")?.title)
            assertEquals(0, db.mvccManager.activeTransactionCount())
            assertEquals(0L, db.mvccManager.undoHistoryBytes())
        } finally {
            db.close()
        }
    }

    @Test
    fun testMvccCommitSyncsFlowsFtsAndCdcRollbackDoesNot() = runBlocking {
        val db = KoreDatabase(testDir, enableCdc = true)
        try {
            val items = db.collection<Item>("notes")
            items.searchableFields({ it.title }, { it.body })

            // Rolled back tx must NOT trigger CDC, FTS, or Flow updates
            val baseSeq = db.cdcManager.getLatestSequence()
            db.beginTransaction().use { tx ->
                tx.collection<Item>("notes").insert("ghost", Item("ghost", "Ghost", "phantomkeyword", 1.0))
            }
            assertEquals(baseSeq, db.cdcManager.getLatestSequence())
            assertTrue(items.searchBM25("phantomkeyword", limit = 5).isEmpty())

            // Start Flow observer waiting for "n1"
            val observed = CompletableDeferred<Item?>()
            val observerJob = launch {
                val emitted = items.observeById("n1").first { it != null }
                observed.complete(emitted)
            }

            // Commit via MVCC transaction
            db.transaction { tx ->
                val c = tx.collection<Item>("notes")
                c.insert("n1", Item("n1", "Reactive", "coroutinestream", 42.0))
            }

            val fromFlow = withTimeout(3000) { observed.await() }
            observerJob.cancel()
            assertEquals("Reactive", fromFlow?.title)

            // BM25 FTS updated on commit
            val ftsHits = items.searchBM25("coroutinestream", limit = 5)
            assertEquals(1, ftsHits.size)
            assertEquals("n1", ftsHits[0].first.id)

            // CDC recorded the mutation
            val mutations = db.getMutationsSince(0L)
            assertTrue(mutations.any { it.collection == "notes" && it.documentId == "n1" })
        } finally {
            db.close()
        }
    }

    @Test
    fun testDiskBackedMutableVectorIndexBoundsRamAndPersists() = runBlocking {
        val dims = 128
        val cacheCapBytes = 64L * 1024L // 64 KB cap (much smaller than 1,500 * 128 * 4 = ~768 KB)
        val rng = Random(1234L)
        val rawVectors = LinkedHashMap<String, FloatArray>(1500)
        for (i in 0 until 1500) {
            rawVectors["v$i"] = FloatArray(dims) { rng.nextFloat() * 2f - 1f }
        }

        val db1 = KoreDatabase(testDir)
        val vecs1 = db1.vectorCollection("disk_vecs") {
            dimensions = dims
            diskBacked = true
            vectorCacheBytes = cacheCapBytes
            maxConnections = 16
            efConstruction = 100
            efSearch = 50
        }
        vecs1.insertBatch(rawVectors)
        vecs1.waitForIndexing()

        // Prove vectors are bounded by LRU cache rather than pinned in JVM heap
        assertTrue(
            "Expected diskVectorCacheBytes (${vecs1.diskVectorCacheBytes}) <= $cacheCapBytes",
            vecs1.diskVectorCacheBytes <= cacheCapBytes
        )
        assertTrue("Expected vecstore file on disk", File(testDir, "vecstore_disk_vecs.bin").exists())

        // Exact self-lookup + prefix funnel search
        val query = rawVectors["v777"]!!
        val hits = vecs1.search(query, limit = 5)
        assertEquals("v777", hits.first().first)
        assertTrue(hits.first().second > 0.99f)

        val funnelHits = vecs1.searchPrefixFunnel(query, limit = 5, coarseDims = 64, oversampleFactor = 8)
        assertTrue("Expected v777 in prefix funnel results", funnelHits.any { it.first == "v777" })

        // Android memory trim clears disk vector LRU cache cleanly
        db1.trimMemory(aggressive = true)
        assertEquals(0L, vecs1.diskVectorCacheBytes)
        // Still searchable from disk after cache eviction
        assertEquals("v777", vecs1.search(query, limit = 1).first().first)

        // Update and delete mutations
        val replacement = FloatArray(dims) { if (it == 0) 1f else 0f }
        vecs1.update("v10", replacement)
        vecs1.delete("v20")
        vecs1.waitForIndexing()
        assertEquals("v10", vecs1.search(replacement, limit = 1).first().first)
        assertFalse(vecs1.search(rawVectors["v20"]!!, limit = 3).any { it.first == "v20" })
        db1.close()

        // Reopen and verify persistence in diskBacked mode
        val db2 = KoreDatabase(testDir)
        try {
            val vecs2 = db2.vectorCollection("disk_vecs") {
                dimensions = dims
                diskBacked = true
                vectorCacheBytes = cacheCapBytes
            }
            vecs2.waitForIndexing()
            assertEquals("v777", vecs2.search(query, limit = 1).first().first)
            assertEquals("v10", vecs2.search(replacement, limit = 1).first().first)
            assertTrue(vecs2.diskVectorCacheBytes <= cacheCapBytes)
        } finally {
            db2.close()
        }
    }
}
