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

package com.pankaj.koredb.engine.mvcc

import com.pankaj.koredb.core.KoreCollection

/**
 * A typed collection interface bound to an active [MvccTransaction].
 *
 * All point reads AND range/prefix/all/query scans execute within the transaction's
 * Snapshot Isolation context, observing both snapshot state and this transaction's uncommitted writes.
 * On commit, reactive Kotlin Flows, BM25 FTS indexes, and CDC logs are updated automatically.
 */
class MvccCollection<T : Any>(
    val tx: MvccTransaction,
    val collection: KoreCollection<T>
) {
    /**
     * Reads a document by ID within the transaction's isolated snapshot.
     */
    fun getById(id: String): T? {
        val key = collection.makeDocKey(id)
        val raw = tx.getRaw(key) ?: return null
        return collection.internalSerializer.deserialize(raw)
    }

    /**
     * Snapshot-isolated range scan returning documents with IDs in `[startId, endId)`.
     */
    fun getByIdRange(startId: String, endId: String): List<T> {
        val startKey = collection.makeDocKey(startId)
        val endKey = collection.makeDocKey(endId)
        val pairs = tx.getRangeWithKeysRaw(startKey, endKey)
        return pairs.map { collection.internalSerializer.deserialize(it.second) }
    }

    /**
     * Snapshot-isolated prefix scan returning documents whose IDs begin with [idPrefix].
     */
    fun getByIdPrefix(idPrefix: String): List<T> {
        val prefixBytes = collection.makeDocKey(idPrefix)
        val pairs = tx.getByPrefixWithKeysRaw(prefixBytes)
        return pairs.map { collection.internalSerializer.deserialize(it.second) }
    }

    /**
     * Returns all documents visible in the transaction's isolated snapshot.
     */
    fun getAll(): List<T> {
        val pairs = tx.getByPrefixWithKeysRaw(collection.makeDocPrefix())
        return pairs.map { collection.internalSerializer.deserialize(it.second) }
    }

    /**
     * Returns the count of documents visible in the transaction's isolated snapshot.
     */
    fun count(): Int = tx.getByPrefixWithKeysRaw(collection.makeDocPrefix()).size

    /**
     * Filters all documents visible in the transaction's isolated snapshot using [predicate].
     */
    fun query(predicate: (T) -> Boolean): List<T> {
        val pairs = tx.getByPrefixWithKeysRaw(collection.makeDocPrefix())
        val out = ArrayList<T>()
        for ((_, raw) in pairs) {
            val doc = collection.internalSerializer.deserialize(raw)
            if (predicate(doc)) out.add(doc)
        }
        return out
    }

    /**
     * Inserts or replaces a document in the transaction's private write buffer.
     */
    fun insert(id: String, document: T) {
        val key = collection.makeDocKey(id)
        val bytes = collection.internalSerializer.serialize(document)
        tx.putRaw(key, bytes)
        collection.stageSecondaryIndices(id, document) { idxKey, marker ->
            tx.putRaw(idxKey, marker)
        }
        tx.recordStagedDocEvent(collection, id, document, bytes, isDelete = false)
    }

    /**
     * Updates an existing document atomically within the transaction.
     */
    fun update(id: String, transform: (T) -> T): T {
        val existing = getById(id)
            ?: throw NoSuchElementException("Document with ID '$id' does not exist in collection '${collection.name}'.")
        val updated = transform(existing)
        insert(id, updated)
        return updated
    }

    /**
     * Deletes a document by ID within the transaction's private write buffer.
     */
    fun delete(id: String) {
        val key = collection.makeDocKey(id)
        tx.deleteRaw(key)
        tx.recordStagedDocEvent(collection, id, null, null, isDelete = true)
    }
}
