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

import com.pankaj.koredb.crypto.AesGcmCrypto
import com.pankaj.koredb.db.KoreDatabase
import com.pankaj.koredb.foundation.SSTableIoMode
import com.pankaj.koredb.foundation.SSTableReader
import com.pankaj.koredb.graph.Edge
import com.pankaj.koredb.graph.Node
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.Serializable
import org.junit.After
import org.junit.Assert.*
import org.junit.Before
import org.junit.Test
import java.io.File
import java.io.RandomAccessFile
import java.util.Random
import java.util.UUID

/**
 * Torture test suite simulating real-world Android storage hazards:
 * - F2FS zero-filled extents & torn WAL power-loss atomicity fuzzing
 * - Mid-flush / mid-compaction / corrupted-footer SSTable crash windows
 * - 25-cycle repeated crash-loop recovery against a ground-truth oracle
 * - Reflection-free [SSTableIoMode.FILE_CHANNEL] full parity & giant-payload scans
 * - Multi-version app upgrades (`V1 -> V2 -> V3 -> V4`, skip-version `V1 -> V4`, and encrypted upgrades)
 */
class PowerLossAndUpgradeTortureTest {

    private lateinit var testDir: File

    @Serializable
    data class Record(val id: String, val group: String, val score: Double, val text: String)

    @Serializable
    data class UserV1(val id: String, val name: String)

    @Serializable
    data class UserV2(val id: String, val name: String, val email: String = "unknown@example.com")

    @Serializable
    data class UserV3(
        val id: String,
        val firstName: String = "",
        val lastName: String = "",
        val email: String = "unknown@example.com"
    )

    @Serializable
    data class UserV4(
        val id: String,
        val firstName: String = "",
        val lastName: String = "",
        val email: String = "unknown@example.com",
        val validUntilMs: Long = Long.MAX_VALUE
    )

    @Serializable
    data class OrderV1(val id: String, val userId: String, val amount: Double)

    @Serializable
    data class OrderV3(val id: String, val userId: String, val amount: Double, val currency: String = "USD")

    @Before
    fun setUp() {
        testDir = File("build/tmp/test_torture_${UUID.randomUUID()}").apply { mkdirs() }
    }

    @After
    fun tearDown() {
        testDir.deleteRecursively()
    }

    // ========================================================================
    // 1. F2FS ZERO-FILLED EXTENT & UNSYNCED TAIL RECOVERY
    // ========================================================================

    @Test
    fun testF2fsZeroFilledWalTailRecovery() = runBlocking {
        val db1 = KoreDB(testDir, durabilityPolicy = DurabilityPolicy.SyncAlways)
        for (i in 0 until 200) {
            db1.writeBatchRaw(listOf("k:$i".toByteArray() to "val:$i".toByteArray()))
        }
        db1.close(flushMemTable = false)

        // Append 4 KB zero-filled extent simulating F2FS post-power-loss preallocated zeros
        val walFile = File(testDir, "kore.wal")
        val originalLen = walFile.length()
        RandomAccessFile(walFile, "rw").use { raf ->
            raf.seek(originalLen)
            raf.write(ByteArray(4096))
        }

        val db2 = KoreDB(testDir, durabilityPolicy = DurabilityPolicy.SyncAlways)
        try {
            assertEquals("WAL tail zeros should have been truncated", originalLen, walFile.length())
            for (i in 0 until 200) {
                assertEquals("val:$i", db2.get("k:$i"))
            }
            // Verify subsequent writes survive another unclean restart
            db2.putRaw("k:after".toByteArray(), "ok".toByteArray())
            db2.close(flushMemTable = false)
        } catch (t: Throwable) {
            db2.close(flushMemTable = false)
            throw t
        }

        val db3 = KoreDB(testDir)
        try {
            assertEquals("ok", db3.get("k:after"))
            assertEquals("val:199", db3.get("k:199"))
        } finally {
            db3.close()
        }
    }

    // ========================================================================
    // 2. SYSTEMATIC BYTE-BOUNDARY TORN-WAL ATOMICITY FUZZING
    // ========================================================================

    @Test
    fun testSystematicTornWalBatchAtomicity() = runBlocking {
        val batchCount = 8
        val keysPerBatch = 5
        val db = KoreDB(testDir, durabilityPolicy = DurabilityPolicy.SyncAlways)
        for (b in 0 until batchCount) {
            val entries = (0 until keysPerBatch).map { j ->
                "b:$b:k:$j".toByteArray() to "payload_batch_${b}_item_${j}".toByteArray()
            }
            db.writeBatchRaw(entries)
        }
        db.close(flushMemTable = false)

        val pristineWal = File(testDir, "kore.wal").readBytes()
        assertTrue(pristineWal.size > 400)

        // Sweep truncation lengths across the last ~40% of the WAL in 13-byte steps
        val startCut = (pristineWal.size * 6) / 10
        var cutOffset = pristineWal.size - 1
        var checkedCuts = 0
        while (cutOffset >= startCut && checkedCuts < 35) {
            val isoDir = File("build/tmp/test_torn_iso_${UUID.randomUUID()}").apply { mkdirs() }
            try {
                File(isoDir, "kore.wal").writeBytes(pristineWal.copyOf(cutOffset))
                val reopened = KoreDB(isoDir)
                try {
                    var seenMissing = false
                    for (b in 0 until batchCount) {
                        var presentInBatch = 0
                        for (j in 0 until keysPerBatch) {
                            if (reopened.get("b:$b:k:$j") != null) presentInBatch++
                        }
                        // Strict all-or-nothing batch atomicity
                        assertTrue(
                            "Torn batch $b at cutOffset=$cutOffset: $presentInBatch/$keysPerBatch keys present",
                            presentInBatch == 0 || presentInBatch == keysPerBatch
                        )
                        if (presentInBatch == 0) {
                            seenMissing = true
                        } else {
                            assertFalse(
                                "Batch $b survived after earlier batch went missing at cutOffset=$cutOffset",
                                seenMissing
                            )
                        }
                    }
                    // At least batch 0 must always be intact at >= 60% WAL length
                    assertNotNull(reopened.get("b:0:k:0"))
                } finally {
                    reopened.close(flushMemTable = false)
                }
            } finally {
                isoDir.deleteRecursively()
            }
            cutOffset -= 13
            checkedCuts++
        }
        assertTrue("Expected at least 20 truncation points checked", checkedCuts >= 20)
    }

    // ========================================================================
    // 3. MID-FLUSH, MID-COMPACTION & CORRUPT-FOOTER CRASH WINDOWS
    // ========================================================================

    @Test
    fun testMidFlushAndMidCompactionPowerLossMatrix() = runBlocking {
        // Window A: kore.wal.old + kore.wal + 0-byte orphan SSTable + MANIFEST.tmp
        val dbA = KoreDB(testDir, durabilityPolicy = DurabilityPolicy.SyncAlways)
        dbA.putRaw("old:1".toByteArray(), "v_old".toByteArray())
        dbA.close(flushMemTable = false)

        val walFile = File(testDir, "kore.wal")
        val savedOldWal = File(testDir, "saved.wal.old")
        walFile.renameTo(savedOldWal)

        val dbA2 = KoreDB(testDir, durabilityPolicy = DurabilityPolicy.SyncAlways)
        dbA2.putRaw("new:1".toByteArray(), "v_new".toByteArray())
        dbA2.close(flushMemTable = false)

        // Restore kore.wal.old right before reopening to simulate crash during flush after WAL rotation
        savedOldWal.renameTo(File(testDir, "kore.wal.old"))

        // Inject 0-byte orphan SSTable, truncated compacted SSTable, and garbage MANIFEST.tmp
        File(testDir, "segment_99.sst").writeBytes(ByteArray(0))
        File(testDir, "compacted_l1_999.sst").writeBytes(ByteArray(64) { 0x5A })
        File(testDir, "MANIFEST.tmp").writeText("nonexistent_segment.sst:0\n")

        val recovered = KoreDB(testDir)
        try {
            assertEquals("v_old", recovered.get("old:1"))
            assertEquals("v_new", recovered.get("new:1"))
            assertTrue(File(testDir, "segment_99.sst.corrupt").exists())
            assertTrue(File(testDir, "compacted_l1_999.sst.corrupt").exists())

            // Flush multiple L0 segments, then inject a corrupt-footer SSTable with invalid bloom offset
            for (seg in 0 until 4) {
                recovered.putRaw("seg:$seg".toByteArray(), "val:$seg".toByteArray())
                recovered.flushMemTableInternal()
            }
            recovered.close()
        } catch (t: Throwable) {
            recovered.close(flushMemTable = false)
            throw t
        }

        // Inject an SSTable with valid magic & version but garbage bloomFilterOffset (tests bounds check!)
        val badFooter = File(testDir, "segment_500.sst")
        val bb = java.nio.ByteBuffer.allocate(32).order(java.nio.ByteOrder.LITTLE_ENDIAN)
        bb.put(ByteArray(16))
        bb.putLong(0x0000_0000_7FFF_FFFFL) // bogus bloom offset past EOF
        bb.putInt(com.pankaj.koredb.foundation.SSTable.VERSION_V1)
        bb.putInt(com.pankaj.koredb.foundation.SSTable.MAGIC_NUMBER)
        badFooter.writeBytes(bb.array())

        val reopened = KoreDB(testDir)
        try {
            assertTrue("Bad-footer SSTable must be quarantined", File(testDir, "segment_500.sst.corrupt").exists())
            for (seg in 0 until 4) {
                assertEquals("val:$seg", reopened.get("seg:$seg"))
            }
            reopened.compact()
            val report = reopened.verifyIntegrity()
            assertTrue(
                "Expected only quarantined .corrupt warnings, got: ${report.issues}",
                report.issues.all { it.startsWith("Quarantined corrupt file present:") }
            )
            assertEquals(3, report.issues.size)
        } finally {
            reopened.close()
        }
    }

    // ========================================================================
    // 4. 25-CYCLE REPEATED CRASH-LOOP TORTURE AGAINST ORACLE
    // ========================================================================

    @Test
    fun testRepeatedCrashLoopTortureAgainstOracle() = runBlocking {
        val rng = Random(2026L)
        val oracle = LinkedHashMap<String, Record>()

        for (cycle in 0 until 25) {
            val db = KoreDatabase(testDir, durabilityPolicy = DurabilityPolicy.SyncAlways)
            try {
                val col = db.collection<Record>("items")
                col.createIndex("group") { it.group }
                col.createNumericIndex("score") { it.score }
                col.searchableFields({ it.text })
                val graph = db.graph()

                // Verify all surviving oracle entries match
                for ((id, expected) in oracle) {
                    assertEquals("Mismatch at cycle $cycle for $id", expected, col.getById(id))
                }

                // Mutate: inserts, updates, deletes
                repeat(12) { idx ->
                    val id = "r_${rng.nextInt(40)}"
                    val rec = Record(id, "g${rng.nextInt(4)}", rng.nextInt(1000).toDouble(), "cycle$cycle token$idx")
                    col.insert(id, rec)
                    oracle[id] = rec
                    graph.putNode(Node(id, labels = setOf("Item"), properties = mapOf("cycle" to "$cycle")))
                    if (idx > 0) {
                        graph.putEdge(Edge(id, "r_${rng.nextInt(40)}", "LINKS"))
                    }
                }
                repeat(3) {
                    val victim = oracle.keys.elementAtOrNull(rng.nextInt(maxOf(1, oracle.size)))
                    if (victim != null) {
                        col.delete(victim)
                        oracle.remove(victim)
                    }
                }

                when (cycle % 4) {
                    0 -> db.engine.flushMemTableInternal()
                    1 -> db.compact()
                    else -> { /* leave in WAL */ }
                }

                // Unclean close (skip MemTable flush)
                db.close(flushMemTable = false)

                // Inject occasional F2FS trailing zeros or garbage tail
                if (cycle % 3 == 0) {
                    val wal = File(testDir, "kore.wal")
                    if (wal.exists()) {
                        RandomAccessFile(wal, "rw").use { raf ->
                            raf.seek(raf.length())
                            raf.write(if (cycle % 2 == 0) ByteArray(256) else byteArrayOf(0xDE.toByte(), 0xAD.toByte(), 0xBE.toByte()))
                        }
                    }
                }
            } catch (t: Throwable) {
                db.close(flushMemTable = false)
                throw t
            }
        }

        val finalDb = KoreDatabase(testDir)
        try {
            val col = finalDb.collection<Record>("items")
            assertEquals(oracle.size, col.count())
            for ((id, expected) in oracle) {
                assertEquals(expected, col.getById(id))
            }
            assertTrue(finalDb.verifyIntegrity().isHealthy)
        } finally {
            finalDb.close()
        }
    }

    // ========================================================================
    // 5. REFLECTION-FREE FILE_CHANNEL MODE FULL PARITY & TORTURE
    // ========================================================================

    @Test
    fun testReflectionFreeFileChannelModeFullParity() = runBlocking {
        val db = KoreDatabase(
            directory = testDir,
            durabilityPolicy = DurabilityPolicy.SyncAlways,
            ioMode = SSTableIoMode.FILE_CHANNEL
        )
        try {
            val col = db.collection<Record>("records")
            col.createIndex("group") { it.group }
            col.createNumericIndex("score") { it.score }
            col.searchableFields({ it.text })

            // Include small docs + giant >300 KB doc spanning multiple sparse blocks
            val batch = LinkedHashMap<String, Record>()
            for (i in 0 until 200) {
                val payload = if (i == 42) "GIANT_${"X".repeat(320_000)}" else "alpha beta item$i"
                batch["id_%03d".format(i)] = Record("id_%03d".format(i), "g${i % 5}", i.toDouble(), payload)
            }
            col.insertBatch(batch)

            val vecs = db.vectorCollection("vecs") { dimensions = 4 }
            vecs.insert("id_001", floatArrayOf(1f, 0f, 0f, 0f))
            vecs.insert("id_002", floatArrayOf(0.9f, 0.1f, 0f, 0f))
            vecs.insert("id_003", floatArrayOf(0f, 1f, 0f, 0f))
            vecs.waitForIndexing()

            db.engine.flushMemTableInternal()
            col.clearCache()
            db.engine.blockCache.clear()

            // Verify SSTableReader directly uses FILE_CHANNEL with zero MappedByteBuffer
            val sstFile = testDir.listFiles { _, name -> name.endsWith(".sst") }!!.first()
            SSTableReader(sstFile, null, SSTableIoMode.FILE_CHANNEL).use { reader ->
                assertEquals(SSTableIoMode.FILE_CHANNEL, reader.activeIoMode)
                assertNotNull(reader.find("doc:records:id_042".toByteArray(Charsets.UTF_8)))
                assertNull(reader.find("doc:records:does_not_exist".toByteArray(Charsets.UTF_8)))
                assertTrue(reader.getBufferSnapshot().capacity() > 300_000)
            }

            // Verify giant payload, range scan, prefix scan, multi-index intersection, BM25, vector scan
            assertTrue(col.getById("id_042")!!.text.startsWith("GIANT_"))
            assertEquals(10, col.getByIdRange("id_010", "id_020").size)
            assertEquals(10, col.getByIdPrefix("id_10").size)
            val intersected = col.query()
                .whereEq("group", "g0")
                .whereBetween("score", 50.0, 150.0)
                .execute()
            assertTrue(intersected.isNotEmpty())
            assertTrue(intersected.all { it.group == "g0" && it.score in 50.0..150.0 })
            assertTrue(col.searchBM25("item7", limit = 5).isNotEmpty())
            assertEquals("id_001", vecs.search(floatArrayOf(1f, 0f, 0f, 0f), limit = 1).first().first)

            // Trigger compaction and verify post-compaction reads in FILE_CHANNEL mode
            for (k in 0 until 4) {
                col.insert("extra_$k", Record("extra_$k", "g0", 999.0, "compact test"))
                db.engine.flushMemTableInternal()
            }
            db.compact()
            col.clearCache()
            assertEquals(204, col.count())
            assertTrue(col.getById("id_042")!!.text.length > 320_000)
            assertTrue(db.verifyIntegrity().isHealthy)
        } finally {
            db.close()
        }
    }

    // ========================================================================
    // 6. MULTI-VERSION APP UPGRADES (SEQUENTIAL, SKIP-VERSION, ENCRYPTED)
    // ========================================================================

    @Test
    fun testMultiVersionSequentialUpgradeV1ToV4() = runBlocking {
        // App V1: JSON users + JSON orders, no indexes
        val dbV1 = KoreDatabase(testDir, targetSchemaVersion = 1)
        dbV1.collection<UserV1>("users").insertBatch(
            mapOf(
                "u1" to UserV1("u1", "Alice Smith"),
                "u2" to UserV1("u2", "Bob Jones")
            )
        )
        dbV1.collection<OrderV1>("orders").insertBatch(
            mapOf(
                "o1" to OrderV1("o1", "u1", 120.0),
                "o2" to OrderV1("o2", "u1", 80.0),
                "o3" to OrderV1("o3", "u2", 50.0)
            )
        )
        dbV1.close()

        // App V2: adds default email, secondary index backfill, and BM25 FTS
        val dbV2 = KoreDatabase(
            directory = testDir,
            targetSchemaVersion = 2,
            onMigrate = { db, oldVer, newVer ->
                assertEquals(1, oldVer)
                assertEquals(2, newVer)
                val uCol = db.collection<UserV2>("users")
                runBlocking {
                    uCol.getAllWithIds().forEach { (id, u) ->
                        uCol.insert(id, u.copy(email = "${id}@company.com"))
                    }
                }
            }
        )
        assertEquals(2, dbV2.schemaVersion)
        val uV2 = dbV2.collection<UserV2>("users")
        uV2.createIndex("email") { it.email }
        assertEquals(1, uV2.getByIndex("email", "u1@company.com").size)
        dbV2.close()

        // App V3: splits name -> firstName/lastName, converts orders to CBOR binaryCollection, adds Graph edges
        val dbV3 = KoreDatabase(
            directory = testDir,
            targetSchemaVersion = 3,
            onMigrate = { db, oldVer, _ ->
                assertEquals(2, oldVer)
                val oldUsers = db.collection<UserV2>("users").getAllWithIds()
                val newUsers = db.collection<UserV3>("users")
                val oldOrders = db.collection<OrderV1>("orders").getAllWithIds()
                val binOrders = db.binaryCollection<OrderV3>("orders_v3")
                val graph = db.graph()
                runBlocking {
                    oldUsers.forEach { (id, u) ->
                        val parts = u.name.split(" ")
                        newUsers.insert(id, UserV3(id, parts.first(), parts.drop(1).joinToString(" "), u.email))
                        graph.putNode(Node(id, labels = setOf("User"), properties = mapOf("email" to u.email)))
                    }
                    oldOrders.forEach { (id, o) ->
                        binOrders.insert(id, OrderV3(o.id, o.userId, o.amount, "USD"))
                        graph.putNode(Node(id, labels = setOf("Order")))
                        graph.putEdge(Edge(o.userId, id, "PLACED"))
                    }
                }
            }
        )
        assertEquals(3, dbV3.schemaVersion)
        assertEquals("Alice", dbV3.collection<UserV3>("users").getById("u1")?.firstName)
        assertEquals(2, dbV3.graph().getOutboundEdges("u1", "PLACED").size)
        dbV3.close()

        // App V4: attaches BiTemporalCompactionFilter, verifies join report & integrity
        val dbV4 = KoreDatabase(
            directory = testDir,
            targetSchemaVersion = 4,
            initialCompactionFilter = BiTemporalCompactionFilter(),
            onMigrate = { db, oldVer, newVer ->
                assertEquals(3, oldVer)
                assertEquals(4, newVer)
                val users = db.collection<UserV4>("users")
                runBlocking {
                    users.getAllWithIds().forEach { (id, u) ->
                        users.insert(id, u.copy(validUntilMs = Long.MAX_VALUE))
                    }
                }
            }
        )
        try {
            assertEquals(4, dbV4.schemaVersion)
            dbV4.compact()
            val report = dbV4.join(
                dbV4.binaryCollection<OrderV3>("orders_v3"),
                dbV4.collection<UserV4>("users")
            )
                .innerJoin()
                .onRightId { it.userId }
                .groupBy { _, u -> u!!.firstName }
                .aggregate { sum("amount") { it.left.amount } }
                .sortByMetric("sum(amount)", descending = true)
                .execute()

            assertEquals("Alice", report[0].key)
            assertEquals(200.0, report[0].getSum("amount")!!, 0.001)
            assertEquals("Bob", report[1].key)
            assertEquals(50.0, report[1].getSum("amount")!!, 0.001)
            assertTrue(dbV4.verifyIntegrity().isHealthy)
        } finally {
            dbV4.close()
        }
    }

    @Test
    fun testSkipVersionUpgradeV1ToV4AndEncryptedMigration() = runBlocking {
        val key = AesGcmCrypto.generateKey()
        val crypto = AesGcmCrypto(key)

        // Open encrypted V1 DB
        val dbV1 = KoreDatabase(testDir, crypto = crypto, targetSchemaVersion = 1)
        dbV1.collection<UserV1>("users").insert("u1", UserV1("u1", "Grace Hopper"))
        dbV1.close()

        // Opening with wrong key must fail decryption without clobbering stored schemaVersion
        val wrongKeyCrypto = AesGcmCrypto(AesGcmCrypto.generateKey())
        var migrationRanWithWrongKey = false
        val badDb = KoreDatabase(
            directory = testDir,
            crypto = wrongKeyCrypto,
            targetSchemaVersion = 4,
            onMigrate = { _, _, _ -> migrationRanWithWrongKey = true }
        )
        assertFalse("Migration must NOT run when decryption fails", migrationRanWithWrongKey)
        badDb.close(flushMemTable = false)

        // Skip-version upgrade V1 -> V4 with correct key
        val visitedSteps = mutableListOf<String>()
        val dbV4 = KoreDatabase(
            directory = testDir,
            crypto = crypto,
            targetSchemaVersion = 4,
            onMigrate = { db, oldVer, newVer ->
                var ver = oldVer
                while (ver < newVer) {
                    visitedSteps.add("$ver->${ver + 1}")
                    if (ver == 1) {
                        val users = db.collection<UserV2>("users")
                        val u1 = users.getById("u1")!!
                        runBlocking { users.insert("u1", u1.copy(email = "grace@navy.mil")) }
                    }
                    ver++
                }
            }
        )
        try {
            assertEquals(listOf("1->2", "2->3", "3->4"), visitedSteps)
            assertEquals(4, dbV4.schemaVersion)
            val u = dbV4.collection<UserV2>("users").getById("u1")
            assertEquals("Grace Hopper", u?.name)
            assertEquals("grace@navy.mil", u?.email)
        } finally {
            dbV4.close()
        }
    }
}
