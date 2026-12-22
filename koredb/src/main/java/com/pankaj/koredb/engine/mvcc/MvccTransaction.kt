package com.pankaj.koredb.engine.mvcc

import com.pankaj.koredb.db.KoreDatabase
import com.pankaj.koredb.engine.KoreDB
import kotlinx.coroutines.runBlocking
import java.util.concurrent.ConcurrentHashMap

/**
 * An isolated transaction operating under Snapshot Isolation.
 *
 * Reads observe state frozen at [snapshotTimestamp]. Writes accumulate locally
 * and are atomically committed to the underlying engine upon successful completion,
 * checking for write-write conflicts.
 */
class MvccTransaction(
    val db: KoreDatabase,
    val snapshotTimestamp: Long,
    private val manager: MvccManager,
    internal val txId: Long = -1L
) : AutoCloseable {

    private val writeBuffer = ConcurrentHashMap<String, Pair<ByteArray, ByteArray>>()
    private val readKeys = ConcurrentHashMap.newKeySet<String>()

    @Volatile
    private var isCommitted = false

    @Volatile
    private var isAborted = false

    internal class StagedDocEvent(
        val collection: com.pankaj.koredb.core.KoreCollection<*>,
        val id: String,
        val doc: Any?,
        val serializedBytes: ByteArray?,
        val isDelete: Boolean
    )

    private val stagedDocEvents = LinkedHashMap<Pair<String, String>, StagedDocEvent>()

    internal fun recordStagedDocEvent(
        collection: com.pankaj.koredb.core.KoreCollection<*>,
        id: String,
        doc: Any?,
        serializedBytes: ByteArray?,
        isDelete: Boolean
    ) {
        synchronized(stagedDocEvents) {
            stagedDocEvents[collection.name to id] = StagedDocEvent(collection, id, doc, serializedBytes, isDelete)
        }
    }

    /**
     * Snapshot-isolated range scan over `[startKey, endKey)`, merging engine state,
     * MVCC undo history, and this transaction's uncommitted write buffer.
     */
    fun getRangeWithKeysRaw(startKey: ByteArray, endKey: ByteArray): List<Pair<ByteArray, ByteArray>> {
        checkActive()
        val merged = manager.scanRangeAtSnapshot(startKey, endKey, snapshotTimestamp) {
            db.engine.getRangeWithKeysRaw(startKey, endKey)
        }
        overlayWriteBuffer(merged, startKey, endKey)
        return merged.entries.map { it.key to it.value }
    }

    /**
     * Snapshot-isolated prefix scan, merging engine state, MVCC undo history,
     * and this transaction's uncommitted write buffer.
     */
    fun getByPrefixWithKeysRaw(prefix: ByteArray): List<Pair<ByteArray, ByteArray>> {
        checkActive()
        val endKey = computePrefixUpperBound(prefix)
        val merged = manager.scanRangeAtSnapshot(prefix, endKey, snapshotTimestamp) {
            db.engine.getByPrefixWithKeysRaw(prefix)
        }
        overlayWriteBuffer(merged, prefix, endKey)
        return merged.entries.map { it.key to it.value }
    }

    private fun overlayWriteBuffer(
        merged: java.util.TreeMap<ByteArray, ByteArray>,
        startKey: ByteArray,
        endKey: ByteArray?
    ) {
        val cmp = com.pankaj.koredb.foundation.ByteArrayComparator
        for ((k, v) in writeBuffer.values) {
            if (cmp.compare(k, startKey) >= 0 && (endKey == null || cmp.compare(k, endKey) < 0)) {
                if (v.contentEquals(KoreDB.TOMBSTONE)) {
                    merged.remove(k)
                } else {
                    merged[k] = v
                }
            }
        }
    }

    private fun computePrefixUpperBound(prefix: ByteArray): ByteArray? {
        val endKey = prefix.copyOf()
        var i = endKey.size - 1
        var carry = true
        while (i >= 0 && carry) {
            val v = (endKey[i].toInt() and 0xFF) + 1
            endKey[i] = v.toByte()
            carry = v > 255
            i--
        }
        return if (carry) null else endKey
    }

    /**
     * Reads raw bytes for a key. Checks local write buffer first before querying database.
     */
    private val readCache = ConcurrentHashMap<String, ByteArray>()

    fun getRaw(key: ByteArray): ByteArray? {
        val keyStr = String(key, Charsets.ISO_8859_1)
        val local = writeBuffer[keyStr]
        if (local != null) {
            val value = local.second
            return if (value.contentEquals(KoreDB.TOMBSTONE)) null else value
        }
        val cached = readCache[keyStr]
        if (cached != null) {
            return if (cached === NULL_SENTINEL) null else cached
        }
        readKeys.add(keyStr)
        val value = manager.readAtSnapshot(keyStr, snapshotTimestamp) { db.engine.getRaw(key) }
        readCache[keyStr] = value ?: NULL_SENTINEL
        return value
    }

    companion object {
        private val NULL_SENTINEL = ByteArray(0)
    }

    /**
     * Puts a key-value pair into the transaction's private write buffer.
     */
    fun putRaw(key: ByteArray, value: ByteArray) {
        checkActive()
        val keyStr = String(key, Charsets.ISO_8859_1)
        writeBuffer[keyStr] = Pair(key, value)
    }

    /**
     * Deletes a key within the transaction's private write buffer.
     */
    fun deleteRaw(key: ByteArray) {
        checkActive()
        val keyStr = String(key, Charsets.ISO_8859_1)
        writeBuffer[keyStr] = Pair(key, KoreDB.TOMBSTONE)
    }

    /**
     * Accesses a typed [MvccCollection] within this transaction.
     */
    inline fun <reified T : Any> collection(name: String): MvccCollection<T> {
        val col = db.collection<T>(name)
        return MvccCollection(this, col)
    }

    /**
     * Accesses a typed [MvccCollection] using an explicit [kotlinx.serialization.KSerializer].
     */
    fun <T : Any> collection(name: String, serializer: kotlinx.serialization.KSerializer<T>): MvccCollection<T> {
        val col = db.collection(name, serializer)
        return MvccCollection(this, col)
    }

    @PublishedApi
    internal var cachedCollectionName: String? = null
    @PublishedApi
    internal var cachedCollectionInstance: MvccCollection<*>? = null

    inline fun <reified T : Any> binaryCollection(name: String): MvccCollection<T> {
        val cached = cachedCollectionInstance
        if (cachedCollectionName == name && cached != null) {
            @Suppress("UNCHECKED_CAST")
            return cached as MvccCollection<T>
        }
        val col = binaryCollection(name, kotlinx.serialization.serializer<T>())
        cachedCollectionName = name
        cachedCollectionInstance = col
        return col
    }

    fun <T : Any> binaryCollection(name: String, serializer: kotlinx.serialization.KSerializer<T>): MvccCollection<T> {
        val col = db.binaryCollection(name, serializer)
        return MvccCollection(this, col)
    }

    /**
     * Commits all buffered mutations with write-write conflict verification.
     */
    fun commit() {
        checkActive()
        if (writeBuffer.isEmpty()) {
            isCommitted = true
            if (txId != -1L) manager.unregisterTransaction(txId)
            return
        }

        manager.captureUndoAndCommit(
            txId = txId,
            snapshotTimestamp = snapshotTimestamp,
            writeBuffer = writeBuffer,
            readEngineRaw = { db.engine.getRaw(it) },
            writeEngineBatch = { db.engine.writeBatchDirect(it, fromMvccCommit = true) }
        )
        db.invalidateCachedDocuments(writeBuffer.keys)
        isCommitted = true

        val eventsSnapshot = synchronized(stagedDocEvents) {
            if (stagedDocEvents.isEmpty()) emptyList()
            else stagedDocEvents.values.toList().also { stagedDocEvents.clear() }
        }
        if (eventsSnapshot.isNotEmpty()) {
            val byCollection = eventsSnapshot.groupBy { it.collection }
            for ((col, events) in byCollection) {
                col.onMvccCommitBatch(events)
            }
        }
    }

    /**
     * Aborts the transaction and discards all pending writes.
     */
    fun rollback() {
        checkActive()
        writeBuffer.clear()
        readCache.clear()
        synchronized(stagedDocEvents) {
            stagedDocEvents.clear()
        }
        isAborted = true
        if (txId != -1L) manager.unregisterTransaction(txId)
    }

    override fun close() {
        if (!isCommitted && !isAborted) {
            rollback()
        }
    }

    private fun checkActive() {
        check(!isCommitted) { "Transaction has already been committed." }
        check(!isAborted) { "Transaction has been aborted." }
    }
}
