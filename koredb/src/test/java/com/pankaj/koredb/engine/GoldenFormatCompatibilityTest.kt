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
import com.pankaj.koredb.foundation.SSTable
import com.pankaj.koredb.foundation.SSTableIoMode
import com.pankaj.koredb.graph.Edge
import com.pankaj.koredb.graph.Node
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.Serializable
import org.junit.Assert.*
import org.junit.Test
import java.io.File
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.util.UUID

/**
 * Frozen `1.0` on-disk binary format compatibility contract.
 *
 * Verifies that checked-in golden fixtures under `src/test/resources/golden_v1/`:
 * - `MANIFEST`, `segment_0.sst` (LZ4 V1 SSTable: JSON + CBOR docs, secondary & numeric indexes, BM25 FTS, Graph)
 * - `kore.wal` (unflushed committed WAL entry)
 * - `hnsw_golden_vecs.bin` (V3 "MHNS" HNSW snapshot)
 * remain readable and healthy under both [SSTableIoMode.MMAP] and [SSTableIoMode.FILE_CHANNEL].
 *
 * To regenerate fixtures intentionally (only for a planned format migration):
 * `./gradlew :koredb:testDebugUnitTest --tests "*.GoldenFormatCompatibilityTest" -Dkoredb.generateGoldenV1=true`
 */
class GoldenFormatCompatibilityTest {

    @Serializable
    data class GoldenProduct(
        val id: String,
        val name: String,
        val category: String,
        val price: Double
    )

    private fun generateGoldenFixturesIfRequested() {
        val dir = File("src/test/resources/golden_v1")
        if (dir.exists()) dir.deleteRecursively()
        dir.mkdirs()

        runBlocking {
            val db = KoreDatabase(dir, durabilityPolicy = DurabilityPolicy.SyncAlways, enableCdc = false)
            val products = db.collection<GoldenProduct>("products")
            products.createIndex("category") { it.category }
            products.createNumericIndex("price") { it.price }
            products.searchableFields({ it.name }, { it.category })
            products.insert("p1", GoldenProduct("p1", "Wireless Headphones", "audio", 99.5))
            products.insert("p2", GoldenProduct("p2", "Mechanical Keyboard", "input", 149.0))

            val binProducts = db.binaryCollection<GoldenProduct>("bin_products")
            binProducts.insert("b1", GoldenProduct("b1", "Studio Monitor", "audio", 299.0))

            val graph = db.graph()
            graph.putNode(Node("u1", labels = setOf("User"), properties = mapOf("name" to "Alice")))
            graph.putNode(Node("p1", labels = setOf("Product"), properties = mapOf("title" to "Headphones")))
            graph.putEdge(Edge("u1", "p1", "BOUGHT"))

            val vecs = db.vectorCollection("golden_vecs") { dimensions = 4 }
            vecs.insert("p1", floatArrayOf(1f, 0f, 0f, 0f))
            vecs.insert("p2", floatArrayOf(0f, 1f, 0f, 0f))
            vecs.waitForIndexing()

            // Flush core dataset into segment_0.sst
            db.engine.flushMemTableInternal()

            // Append one unflushed committed record into kore.wal
            products.insert("p_wal", GoldenProduct("p_wal", "USB Cable", "accessories", 12.0))

            db.close(flushMemTable = false)
            // Remove transient lock file before checking in fixtures
            File(dir, "kore.lock").delete()
        }
    }

    private fun copyGoldenToTemp(): File {
        val tempDir = File("build/tmp/test_golden_${UUID.randomUUID()}").apply { mkdirs() }
        val goldenDir = File("src/test/resources/golden_v1")
        assertTrue(
            "Missing golden_v1 fixture directory at ${goldenDir.absolutePath}",
            goldenDir.exists() && goldenDir.isDirectory
        )
        goldenDir.listFiles()?.forEach { src ->
            if (src.isFile) {
                src.copyTo(File(tempDir, src.name), overwrite = true)
            }
        }
        return tempDir
    }

    @Test
    fun testGoldenV1BinaryFormatCompatibilityMmapAndFileChannel() = runBlocking {
        if (System.getenv("KOREDB_GENERATE_GOLDEN_V1") == "true" ||
            System.getProperty("koredb.generateGoldenV1") == "true"
        ) {
            generateGoldenFixturesIfRequested()
        }

        for (mode in listOf(SSTableIoMode.MMAP, SSTableIoMode.FILE_CHANNEL)) {
            val dir = copyGoldenToTemp()
            try {
                // 1. Validate frozen binary headers/footers explicitly
                val sst = File(dir, "segment_0.sst")
                assertTrue("Expected segment_0.sst fixture", sst.exists())
                val sstBytes = sst.readBytes()
                val sstFooter = ByteBuffer.wrap(sstBytes, sstBytes.size - 16, 16).order(ByteOrder.LITTLE_ENDIAN)
                sstFooter.long // bloomOffset
                val versionAndCodec = sstFooter.int
                val magic = sstFooter.int
                assertEquals(SSTable.MAGIC_NUMBER, magic)
                assertEquals(SSTable.VERSION_V1, versionAndCodec and 0x00FFFFFF)

                val hnswFile = File(dir, "hnsw_golden_vecs.bin")
                assertTrue("Expected hnsw_golden_vecs.bin fixture", hnswFile.exists())
                val hnswHdr = ByteBuffer.wrap(hnswFile.readBytes(), 0, 8).order(ByteOrder.BIG_ENDIAN)
                assertEquals(0x4D484E53, hnswHdr.int) // "MHNS"
                assertEquals(3, hnswHdr.int)          // version 3

                assertTrue("Expected kore.wal fixture", File(dir, "kore.wal").exists())

                // 2. Open with KoreDatabase in target IO mode and verify every pillar
                val db = KoreDatabase(dir, ioMode = mode)
                try {
                    assertTrue(
                        "Integrity check failed in $mode: ${db.verifyIntegrity().issues}",
                        db.verifyIntegrity().isHealthy
                    )

                    val products = db.collection<GoldenProduct>("products")
                    products.createIndex("category") { it.category }
                    products.createNumericIndex("price") { it.price }
                    products.searchableFields({ it.name }, { it.category })

                    // SSTable + WAL records
                    assertEquals("Wireless Headphones", products.getById("p1")?.name)
                    assertEquals("Mechanical Keyboard", products.getById("p2")?.name)
                    assertEquals("USB Cable", products.getById("p_wal")?.name)

                    // CBOR binary collection
                    val binProducts = db.binaryCollection<GoldenProduct>("bin_products")
                    assertEquals("Studio Monitor", binProducts.getById("b1")?.name)

                    // Secondary & numeric range indexes
                    assertEquals(listOf("p1"), products.getByIndex("category", "audio").map { it.id })
                    assertEquals(listOf("p2"), products.getByNumericRange("price", 100.0, 200.0).map { it.id })

                    // BM25 FTS
                    assertEquals("p2", products.searchBM25("keyboard", limit = 5).firstOrNull()?.first?.id)

                    // Property Graph
                    val graph = db.graph()
                    assertEquals("Alice", graph.getNode("u1")?.properties?.get("name"))
                    assertEquals(listOf("p1"), graph.getOutboundEdges("u1", "BOUGHT").map { it.targetId })

                    // HNSW Vector Snapshot
                    val vecs = db.vectorCollection("golden_vecs") { dimensions = 4 }
                    vecs.waitForIndexing()
                    assertEquals("p1", vecs.search(floatArrayOf(1f, 0f, 0f, 0f), limit = 1).first().first)
                } finally {
                    db.close()
                }
            } finally {
                dir.deleteRecursively()
            }
        }
    }
}
