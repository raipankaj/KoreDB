package com.pankaj.koredb.engine.mvcc

import com.pankaj.koredb.foundation.ByteArrayComparator
import java.util.ArrayDeque
import java.util.TreeMap
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentSkipListMap
import java.util.concurrent.atomic.AtomicLong

/**
 * Coordinates MVCC snapshot timestamps, point-in-time read history (undo log),
 * transaction commits, and write-write conflict detection.
 */
class MvccManager {

    private val monotonicClock = AtomicLong(1)
    private val txIdGenerator = AtomicLong(0)
    private val commitEpoch = AtomicLong(0)
    val commitLock = Any()

    // Tracks the commit timestamp of the latest mutation for each key
    private val keyLastCommit = ConcurrentHashMap<String, Long>()

    // Tracks active transactions: txId -> snapshotTimestamp
    private val activeSnapshots = ConcurrentHashMap<Long, Long>()

    private class VersionedValue(
        val replacedAtTs: Long,
        val previousValue: ByteArray?
    )

    private class FoundVersion(val value: ByteArray?)

    // Per-key undo chain ordered ascending by replacedAtTs
    private val versionHistory = ConcurrentHashMap<String, ArrayDeque<VersionedValue>>()
    // Sorted key index over versionHistory for O(log U + K_undo) snapshot range scans
    private val undoKeyIndex = ConcurrentSkipListMap<ByteArray, String>(ByteArrayComparator)
    private val undoBytes = AtomicLong(0L)

    /**
     * Obtains the current logical timestamp to establish a consistent read snapshot.
     * Prefer [registerTransaction] for true point-in-time snapshot isolation.
     */
    fun beginSnapshot(): Long = monotonicClock.get()

    /**
     * Atomically registers a new transaction and captures its snapshot timestamp.
     * Returns `Pair(txId, snapshotTimestamp)`.
     */
    internal fun registerTransaction(): Pair<Long, Long> {
        synchronized(commitLock) {
            val txId = txIdGenerator.incrementAndGet()
            val snap = monotonicClock.get()
            activeSnapshots[txId] = snap
            return txId to snap
        }
    }

    /**
     * Unregisters an active transaction and prunes obsolete undo/conflict history.
     * Idempotent.
     */
    internal fun unregisterTransaction(txId: Long) {
        if (txId == -1L) return
        val removed = activeSnapshots.remove(txId)
        if (removed != null) {
            synchronized(commitLock) {
                if (activeSnapshots.isEmpty() || versionHistory.isNotEmpty() || keyLastCommit.size > KEY_COMMIT_PRUNE_THRESHOLD) {
                    pruneHistoryLocked()
                }
            }
        }
    }

    fun hasActiveTransactions(): Boolean = activeSnapshots.isNotEmpty()

    fun activeTransactionCount(): Int = activeSnapshots.size

    fun trackedCommitKeysCount(): Int = keyLastCommit.size

    fun undoHistoryBytes(): Long = undoBytes.get()

    /**
     * Checks for write-write conflicts before committing a transaction.
     * Throws [MvccConflictException] if any key modified in this transaction
     * was committed by another concurrent transaction after [snapshotTimestamp].
     */
    fun validateNoConflicts(snapshotTimestamp: Long, writeKeys: Set<String>) {
        for (key in writeKeys) {
            val lastCommit = keyLastCommit[key]
            if (lastCommit != null && lastCommit > snapshotTimestamp) {
                throw MvccConflictException(
                    "Write-write conflict detected on key '$key'. " +
                    "Committed at timestamp $lastCommit > transaction snapshot $snapshotTimestamp."
                )
            }
        }
    }

    /**
     * Advances the clock and records the commit timestamp for all modified keys.
     */
    fun recordCommit(writeKeys: Set<String>): Long {
        val commitTimestamp = monotonicClock.incrementAndGet()
        for (key in writeKeys) {
            keyLastCommit[key] = commitTimestamp
        }
        return commitTimestamp
    }

    /**
     * Reads the value of [keyStr] as it existed at [snapshotTs].
     */
    internal fun readAtSnapshot(
        keyStr: String,
        snapshotTs: Long,
        readLatest: () -> ByteArray?
    ): ByteArray? {
        val before = findUndoVersion(keyStr, snapshotTs)
        if (before != null) return before.value

        val latest = readLatest()

        val after = findUndoVersion(keyStr, snapshotTs)
        if (after != null) return after.value

        return latest
    }

    private fun findUndoVersion(keyStr: String, snapshotTs: Long): FoundVersion? {
        val deque = versionHistory[keyStr] ?: return null
        synchronized(deque) {
            for (entry in deque) {
                if (entry.replacedAtTs > snapshotTs) {
                    return FoundVersion(entry.previousValue)
                }
            }
        }
        return null
    }

    /**
     * Executes a snapshot-isolated range scan by merging latest engine state with
     * undo records committed after [snapshotTs]. Retries if a concurrent commit raced mid-scan.
     */
    internal fun scanRangeAtSnapshot(
        startKey: ByteArray,
        endKey: ByteArray?,
        snapshotTs: Long,
        scanEngine: () -> List<Pair<ByteArray, ByteArray>>
    ): TreeMap<ByteArray, ByteArray> {
        var result = TreeMap<ByteArray, ByteArray>(ByteArrayComparator)
        repeat(4) {
            val epochBefore = commitEpoch.get()
            val merged = TreeMap<ByteArray, ByteArray>(ByteArrayComparator)
            for ((k, v) in scanEngine()) {
                merged[k] = v
            }

            if (undoKeyIndex.isNotEmpty()) {
                val undoSlice = if (endKey != null) {
                    undoKeyIndex.subMap(startKey, true, endKey, false)
                } else {
                    undoKeyIndex.tailMap(startKey, true)
                }
                for ((keyBytes, keyStr) in undoSlice) {
                    val found = findUndoVersion(keyStr, snapshotTs) ?: continue
                    val prev = found.value
                    if (prev == null) {
                        merged.remove(keyBytes)
                    } else {
                        merged[keyBytes] = prev
                    }
                }
            }

            result = merged
            if (commitEpoch.get() == epochBefore) {
                return result
            }
        }
        return result
    }

    private fun appendUndo(keyBytes: ByteArray, keyStr: String, replacedAtTs: Long, previousValue: ByteArray?) {
        val entryBytes = (previousValue?.size ?: 0).toLong() + ENTRY_OVERHEAD_BYTES
        val deque = versionHistory.computeIfAbsent(keyStr) { ArrayDeque() }
        synchronized(deque) {
            deque.addLast(VersionedValue(replacedAtTs, previousValue))
        }
        undoKeyIndex[keyBytes] = keyStr
        undoBytes.addAndGet(entryBytes)
    }

    /**
     * Validates conflicts, captures undo values for older active snapshots, writes the batch,
     * records commit timestamps, unregisters [txId], and prunes obsolete history.
     */
    internal fun captureUndoAndCommit(
        txId: Long,
        snapshotTimestamp: Long,
        writeBuffer: Map<String, Pair<ByteArray, ByteArray>>,
        readEngineRaw: (ByteArray) -> ByteArray?,
        writeEngineBatch: (Collection<Pair<ByteArray, ByteArray>>) -> Unit
    ): Long {
        synchronized(commitLock) {
            try {
                validateNoConflicts(snapshotTimestamp, writeBuffer.keys)
            } catch (e: MvccConflictException) {
                if (txId != -1L) {
                    activeSnapshots.remove(txId)
                }
                pruneHistoryLocked()
                throw e
            }

            val commitTs = monotonicClock.get() + 1
            val minOtherSnap = activeSnapshots.entries.asSequence()
                .filter { it.key != txId }
                .minOfOrNull { it.value }

            if (minOtherSnap != null && minOtherSnap < commitTs && undoBytes.get() < MAX_UNDO_BYTES) {
                for ((keyStr, pair) in writeBuffer) {
                    if (undoBytes.get() >= MAX_UNDO_BYTES) break
                    val prevVal = readEngineRaw(pair.first)
                    appendUndo(pair.first, keyStr, commitTs, prevVal)
                }
            }

            writeEngineBatch(writeBuffer.values)

            monotonicClock.set(commitTs)
            commitEpoch.incrementAndGet()
            for (keyStr in writeBuffer.keys) {
                keyLastCommit[keyStr] = commitTs
            }

            if (txId != -1L) {
                activeSnapshots.remove(txId)
            }
            pruneHistoryLocked()
            return commitTs
        }
    }

    /**
     * Executes a non-transactional write batch while preserving Snapshot Isolation undo records
     * for any currently active MVCC transactions. Lock order is strictly `commitLock -> writeDirectLock`.
     */
    internal fun executeExternalWriteWithUndo(
        batch: List<Pair<ByteArray, ByteArray>>,
        readEngineRaw: (ByteArray) -> ByteArray?,
        writeAction: () -> Unit
    ) {
        synchronized(commitLock) {
            if (activeSnapshots.isEmpty()) {
                writeAction()
                return
            }

            val commitTs = monotonicClock.incrementAndGet()
            val canRecordUndo = undoBytes.get() < MAX_UNDO_BYTES
            val seenKeys = HashSet<String>(batch.size * 2)

            for (pair in batch) {
                val keyBytes = pair.first
                val keyStr = String(keyBytes, Charsets.ISO_8859_1)
                if (seenKeys.add(keyStr)) {
                    if (canRecordUndo && undoBytes.get() < MAX_UNDO_BYTES) {
                        val prevVal = readEngineRaw(keyBytes)
                        appendUndo(keyBytes, keyStr, commitTs, prevVal)
                    }
                    keyLastCommit[keyStr] = commitTs
                }
            }

            commitEpoch.incrementAndGet()
            writeAction()
        }
    }

    private fun pruneHistoryLocked() {
        val minSnap = activeSnapshots.values.minOrNull()
        if (minSnap == null) {
            versionHistory.clear()
            undoKeyIndex.clear()
            undoBytes.set(0L)
            if (keyLastCommit.size > KEY_COMMIT_PRUNE_THRESHOLD) {
                val currentTs = monotonicClock.get()
                val iter = keyLastCommit.entries.iterator()
                while (iter.hasNext()) {
                    if (iter.next().value <= currentTs) {
                        iter.remove()
                    }
                }
            }
            return
        }

        val histIter = versionHistory.entries.iterator()
        while (histIter.hasNext()) {
            val (keyStr, deque) = histIter.next()
            var removedBytes = 0L
            var isEmpty: Boolean
            synchronized(deque) {
                while (deque.isNotEmpty() && deque.peekFirst()!!.replacedAtTs <= minSnap) {
                    val dropped = deque.pollFirst()!!
                    removedBytes += (dropped.previousValue?.size ?: 0).toLong() + ENTRY_OVERHEAD_BYTES
                }
                isEmpty = deque.isEmpty()
            }
            if (removedBytes > 0L) {
                undoBytes.addAndGet(-removedBytes)
            }
            if (isEmpty) {
                histIter.remove()
                undoKeyIndex.remove(keyStr.toByteArray(Charsets.ISO_8859_1))
            }
        }
        if (undoBytes.get() < 0L) {
            undoBytes.set(0L)
        }

        if (keyLastCommit.size > KEY_COMMIT_PRUNE_THRESHOLD) {
            val iter = keyLastCommit.entries.iterator()
            while (iter.hasNext()) {
                if (iter.next().value <= minSnap) {
                    iter.remove()
                }
            }
        }
    }

    fun clear() {
        synchronized(commitLock) {
            keyLastCommit.clear()
            activeSnapshots.clear()
            versionHistory.clear()
            undoKeyIndex.clear()
            undoBytes.set(0L)
            monotonicClock.set(1)
            txIdGenerator.set(0)
            commitEpoch.set(0)
        }
    }

    companion object {
        const val MAX_UNDO_BYTES: Long = 32L * 1024L * 1024L
        const val KEY_COMMIT_PRUNE_THRESHOLD: Int = 16_384
        private const val ENTRY_OVERHEAD_BYTES: Long = 48L
    }
}
