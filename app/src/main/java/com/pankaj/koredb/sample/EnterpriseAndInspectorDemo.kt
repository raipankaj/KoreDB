package com.pankaj.koredb.sample

import android.content.Context
import com.pankaj.koredb.crypto.AesGcmCrypto
import com.pankaj.koredb.db.KoreDatabase
import com.pankaj.koredb.engine.DurabilityPolicy
import com.pankaj.koredb.foundation.SSTableIoMode
import kotlinx.serialization.Serializable
import java.io.File

/**
 * Showcases production capabilities: live telemetry, BlockCache hit ratio, AES-256-GCM encryption,
 * reflection-free `SSTableIoMode.FILE_CHANNEL`, snapshot backup/restore, compaction, integrity checks,
 * and the loopback `KoreInspectorServer`.
 */
object EnterpriseAndInspectorDemo {

    @Serializable
    private data class SecretToken(val id: String, val token: String)

    suspend fun run(context: Context, db: KoreDatabase, inspectorPort: Int?): DemoExecutionResult {
        val start = System.currentTimeMillis()

        // 1. Encrypted AES-256-GCM database round-trip in isolated cache dir
        val encDir = File(context.cacheDir, "koredb_enc_demo").apply { deleteRecursively(); mkdirs() }
        val key = AesGcmCrypto.generateKey()
        val encDb = KoreDatabase(
            directory = encDir,
            crypto = AesGcmCrypto(key),
            durabilityPolicy = DurabilityPolicy.SyncAlways,
            ioMode = SSTableIoMode.FILE_CHANNEL
        )
        val encOk = try {
            val secrets = encDb.collection<SecretToken>("secrets")
            secrets.insert("t1", SecretToken("t1", "sk_local_only_demo"))
            encDb.compact()
            secrets.clearCache()
            secrets.getById("t1")?.token == "sk_local_only_demo"
        } finally {
            encDb.close()
            encDir.deleteRecursively()
        }

        // 2. Consistent snapshot backup + integrity verification
        val backupDir = File(context.cacheDir, "koredb_backup_demo").apply { deleteRecursively(); mkdirs() }
        val backupMeta = try {
            db.createBackup(backupDir)
        } finally {
            backupDir.deleteRecursively()
        }

        val integrity = db.verifyIntegrity()
        val m = db.getMetrics()
        val bc = db.engine.blockCache
        val totalLookups = bc.hits.get() + bc.misses.get()
        val hitPct = if (totalLookups > 0L) (bc.hits.get() * 100.0 / totalLookups) else 0.0

        val elapsed = System.currentTimeMillis() - start
        val lines = listOf(
            "Durability: ${db.durabilityPolicy::class.simpleName} | IO mode: ${db.ioMode}",
            "Reads: ${m.readCount} | Writes: ${m.writeCount} | WAL syncs: ${m.walSyncCount}",
            "SSTables: ${m.activeSSTables} | Compactions: ${m.compactionCount} | Disk: ${m.totalDiskUsageBytes / 1024} KB",
            "BlockCache: ${bc.entryCount} entries (${bc.sizeBytes / 1024} KB, ${"%.1f".format(hitPct)}% hit)",
            "AES-256-GCM + FILE_CHANNEL round-trip: ${if (encOk) "PASS" else "FAIL"}",
            "Snapshot backup: ${backupMeta.sstableFiles.size} SSTables (${backupMeta.totalSizeBytes / 1024} KB)",
            "Integrity check: ${if (integrity.isHealthy) "HEALTHY" else "ISSUES (${integrity.issues.size})"}",
            if (inspectorPort != null) "Inspector live: http://127.0.0.1:$inspectorPort (adb forward tcp:$inspectorPort tcp:$inspectorPort)"
            else "Inspector stopped"
        )
        return DemoExecutionResult(
            title = "Enterprise Engine & Inspector",
            durationMs = elapsed,
            summary = "Verified AES-256-GCM + FILE_CHANNEL, backup snapshot & live integrity check.",
            lines = lines
        )
    }
}
