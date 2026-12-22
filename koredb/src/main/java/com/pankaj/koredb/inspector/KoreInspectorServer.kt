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

package com.pankaj.koredb.inspector

import com.pankaj.koredb.db.KoreDatabase
import com.pankaj.koredb.fts.FtsIndex
import com.pankaj.koredb.graph.GraphExport
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import java.io.BufferedInputStream
import java.io.ByteArrayOutputStream
import java.io.OutputStream
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.URLDecoder
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Lightweight, loopback-only (`127.0.0.1`) live database inspector web server for KoreDB.
 *
 * Designed for debug builds over `adb forward tcp:<port> tcp:<port>`. Zero external dependencies.
 * Provides live telemetry, collection browsing/editing, BM25 search, vector stats, graph/Mermaid
 * visualization, raw LSM key inspection, integrity verification, and maintenance actions.
 */
class KoreInspectorServer(
    private val db: KoreDatabase,
    val port: Int = 8787,
    val readOnly: Boolean = false
) : AutoCloseable {

    private val running = AtomicBoolean(false)
    @Volatile
    private var serverSocket: ServerSocket? = null
    private var acceptThread: Thread? = null
    private var executor: ExecutorService? = null

    val isRunning: Boolean get() = running.get()

    val boundPort: Int get() = serverSocket?.localPort ?: -1

    fun start(): KoreInspectorServer {
        if (!running.compareAndSet(false, true)) return this
        val socket = ServerSocket(port, 50, InetAddress.getLoopbackAddress())
        serverSocket = socket
        val pool = Executors.newFixedThreadPool(WORKER_THREADS) { runnable ->
            Thread(runnable, "KoreInspector-Worker").apply { isDaemon = true }
        }
        executor = pool
        val thread = Thread({
            while (running.get()) {
                val client = try {
                    socket.accept()
                } catch (_: Exception) {
                    if (!running.get()) break
                    continue
                }
                pool.execute { handleClient(client) }
            }
        }, "KoreInspector-Accept").apply { isDaemon = true }
        acceptThread = thread
        thread.start()
        return this
    }

    fun stop() {
        if (!running.compareAndSet(true, false)) return
        try {
            serverSocket?.close()
        } catch (_: Exception) {}
        serverSocket = null
        executor?.shutdownNow()
        executor = null
        acceptThread = null
    }

    override fun close() = stop()

    private class HttpRequest(
        val method: String,
        val path: String,
        val query: Map<String, String>,
        val body: ByteArray
    )

    private fun handleClient(socket: Socket) {
        socket.use { s ->
            try {
                s.soTimeout = SOCKET_TIMEOUT_MS
                val input = BufferedInputStream(s.getInputStream())
                val out = s.getOutputStream()

                val req = parseRequest(input, out) ?: return
                routeRequest(req, out)
            } catch (_: Exception) {
                // Client disconnected or malformed request
            }
        }
    }

    private fun parseRequest(input: BufferedInputStream, out: OutputStream): HttpRequest? {
        val headerBuf = ByteArrayOutputStream(512)
        var matched = 0
        while (true) {
            val b = input.read()
            if (b == -1) return null
            headerBuf.write(b)
            if (headerBuf.size() > MAX_HEADER_BYTES) {
                writeJson(out, 400, "Bad Request", buildJsonObject { put("error", "Headers too large") })
                return null
            }
            matched = when {
                matched == 0 && b == '\r'.code -> 1
                matched == 1 && b == '\n'.code -> 2
                matched == 2 && b == '\r'.code -> 3
                matched == 3 && b == '\n'.code -> 4
                b == '\r'.code -> 1
                else -> 0
            }
            if (matched == 4) break
        }

        val headerText = headerBuf.toString(Charsets.ISO_8859_1.name())
        val lines = headerText.split("\r\n")
        if (lines.isEmpty()) return null
        val reqParts = lines[0].split(' ')
        if (reqParts.size < 2) {
            writeJson(out, 400, "Bad Request", buildJsonObject { put("error", "Malformed request line") })
            return null
        }

        val method = reqParts[0].uppercase()
        val rawTarget = reqParts[1]
        val qIdx = rawTarget.indexOf('?')
        val rawPath = if (qIdx >= 0) rawTarget.substring(0, qIdx) else rawTarget
        val queryStr = if (qIdx >= 0) rawTarget.substring(qIdx + 1) else ""

        val query = LinkedHashMap<String, String>()
        if (queryStr.isNotEmpty()) {
            for (pair in queryStr.split('&')) {
                if (pair.isEmpty()) continue
                val eq = pair.indexOf('=')
                if (eq >= 0) {
                    query[urlDecode(pair.substring(0, eq))] = urlDecode(pair.substring(eq + 1))
                } else {
                    query[urlDecode(pair)] = ""
                }
            }
        }

        var contentLength = 0
        for (i in 1 until lines.size) {
            val line = lines[i]
            val colon = line.indexOf(':')
            if (colon <= 0) continue
            val name = line.substring(0, colon).trim()
            if (name.equals("Content-Length", ignoreCase = true)) {
                contentLength = line.substring(colon + 1).trim().toIntOrNull() ?: 0
            }
        }

        if (contentLength < 0 || contentLength > MAX_BODY_BYTES) {
            writeJson(out, 413, "Payload Too Large", buildJsonObject {
                put("error", "Body exceeds maximum allowed size of $MAX_BODY_BYTES bytes")
            })
            return null
        }

        val body = if (contentLength > 0) {
            val buf = ByteArray(contentLength)
            var readTotal = 0
            while (readTotal < contentLength) {
                val n = input.read(buf, readTotal, contentLength - readTotal)
                if (n <= 0) break
                readTotal += n
            }
            if (readTotal == contentLength) buf else buf.copyOf(readTotal)
        } else {
            ByteArray(0)
        }

        return HttpRequest(method, urlDecodePath(rawPath), query, body)
    }

    private fun routeRequest(req: HttpRequest, out: OutputStream) {
        try {
            val path = req.path
            when {
                path == "/" && req.method == "GET" -> {
                    writeResponse(out, 200, "OK", "text/html; charset=utf-8", KoreInspectorUi.HTML.toByteArray(Charsets.UTF_8))
                }
                path == "/api/overview" && req.method == "GET" -> handleOverview(out)
                path == "/api/collections" && req.method == "GET" -> handleCollections(out)
                path == "/api/vectors" && req.method == "GET" -> handleVectors(out)
                path == "/api/graph" && req.method == "GET" -> handleGraph(req, out)
                path == "/api/kv" && req.method == "GET" -> handleKv(req, out)
                path == "/api/integrity" && req.method == "GET" -> handleIntegrity(out)
                path.startsWith("/api/actions/") -> handleAction(req, path.removePrefix("/api/actions/"), out)
                path.startsWith("/api/collections/") -> handleCollectionRoute(req, path.removePrefix("/api/collections/"), out)
                else -> writeJson(out, 404, "Not Found", buildJsonObject { put("error", "Route not found: $path") })
            }
        } catch (e: Exception) {
            writeJson(out, 500, "Internal Server Error", buildJsonObject {
                put("error", e.message ?: e::class.java.simpleName)
            })
        }
    }

    private fun handleOverview(out: OutputStream) {
        val m = db.getMetrics()
        val bc = db.engine.blockCache
        val hits = bc.hits.get()
        val misses = bc.misses.get()
        val hitRatio = if (hits + misses > 0L) hits.toDouble() / (hits + misses) else 0.0
        val regCols = db.getRegisteredCollections()
        val regVecs = db.getRegisteredVectorCollections()

        writeJson(out, 200, "OK", buildJsonObject {
            put("readOnly", readOnly)
            put("port", boundPort)
            put("metrics", buildJsonObject {
                put("readCount", m.readCount)
                put("writeCount", m.writeCount)
                put("compactionCount", m.compactionCount)
                put("activeSSTables", m.activeSSTables)
                put("memTableEntries", m.memTableEntries)
                put("memTableSizeBytes", m.memTableSizeBytes)
                put("totalDiskUsageBytes", m.totalDiskUsageBytes)
                put("walSyncCount", m.walSyncCount)
            })
            put("blockCache", buildJsonObject {
                put("hits", hits)
                put("misses", misses)
                put("hitRatio", hitRatio)
                put("sizeBytes", bc.sizeBytes)
                put("entryCount", bc.entryCount)
            })
            put("mvcc", buildJsonObject {
                put("activeTransactions", db.mvccManager.activeTransactionCount())
                put("trackedCommitKeys", db.mvccManager.trackedCommitKeysCount())
                put("undoHistoryBytes", db.mvccManager.undoHistoryBytes())
            })
            put("registeredCollections", regCols.size)
            put("registeredVectors", regVecs.size)
        })
    }

    private fun handleCollections(out: OutputStream) {
        val regCols = db.getRegisteredCollections()
        val infoMap = LinkedHashMap<String, JsonObject>()

        for ((_, col) in regCols) {
            infoMap[col.name] = buildJsonObject {
                put("name", col.name)
                put("registered", true)
                put("cacheEntries", col.cacheEntryCount)
                put("cacheSizeBytes", col.cacheSizeBytes)
                put("ftsCachedTerms", col.ftsIndex.cachedTermCount)
            }
        }

        // Discover on-disk collections by scanning doc: keys (bounded cap for safety)
        val docPrefix = "doc:".toByteArray(Charsets.UTF_8)
        val sampleKeys = db.engine.getKeysByPrefixRaw(docPrefix, limit = MAX_DISCOVERY_KEYS)
        for (k in sampleKeys) {
            val rest = String(k, docPrefix.size, k.size - docPrefix.size, Charsets.UTF_8)
            val colon = rest.indexOf(':')
            if (colon <= 0) continue
            val name = rest.substring(0, colon)
            if (!infoMap.containsKey(name)) {
                infoMap[name] = buildJsonObject {
                    put("name", name)
                    put("registered", false)
                    put("cacheEntries", 0)
                    put("cacheSizeBytes", 0L)
                    put("ftsCachedTerms", 0)
                }
            }
        }

        writeJson(out, 200, "OK", buildJsonObject {
            put("collections", JsonArray(infoMap.values.toList()))
        })
    }

    private fun handleCollectionRoute(req: HttpRequest, tail: String, out: OutputStream) {
        val segments = tail.split('/')
        if (segments.size < 2) {
            writeJson(out, 404, "Not Found", buildJsonObject { put("error", "Invalid collection route") })
            return
        }
        val name = segments[0]
        val action = segments[1]

        when {
            action == "docs" && segments.size == 2 && req.method == "GET" -> {
                val limit = (req.query["limit"]?.toIntOrNull() ?: 50).coerceIn(1, 500)
                val offset = (req.query["offset"]?.toIntOrNull() ?: 0).coerceAtLeast(0)
                val idPrefix = req.query["prefix"] ?: ""
                val fullPrefixStr = "doc:$name:${escapeKeyPart(idPrefix)}"
                val fullPrefix = fullPrefixStr.toByteArray(Charsets.UTF_8)
                val baseLen = "doc:$name:".toByteArray(Charsets.UTF_8).size
                val pairs = db.engine.getByPrefixWithKeysRaw(fullPrefix, limit = limit, offset = offset)

                val docsArr = buildJsonArray {
                    for ((k, v) in pairs) {
                        val escapedId = if (k.size >= baseLen) {
                            String(k, baseLen, k.size - baseLen, Charsets.UTF_8)
                        } else ""
                        val id = unescapeKeyPart(escapedId)
                        val (format, preview) = formatValue(v)
                        add(buildJsonObject {
                            put("id", id)
                            put("sizeBytes", v.size)
                            put("format", format)
                            put("value", preview)
                        })
                    }
                }
                writeJson(out, 200, "OK", buildJsonObject {
                    put("collection", name)
                    put("offset", offset)
                    put("limit", limit)
                    put("docs", docsArr)
                })
            }

            action == "docs" && segments.size >= 3 && req.method == "PUT" -> {
                if (rejectIfReadOnly(out)) return
                val id = segments.subList(2, segments.size).joinToString("/")
                val keyStr = "doc:$name:${escapeKeyPart(id)}"
                val keyBytes = keyStr.toByteArray(Charsets.UTF_8)
                db.engine.writeBatchDirect(listOf(keyBytes to req.body))
                db.invalidateCachedDocuments(setOf(keyStr))
                writeJson(out, 200, "OK", buildJsonObject {
                    put("ok", true)
                    put("collection", name)
                    put("id", id)
                    put("sizeBytes", req.body.size)
                })
            }

            action == "docs" && segments.size >= 3 && req.method == "DELETE" -> {
                if (rejectIfReadOnly(out)) return
                val id = segments.subList(2, segments.size).joinToString("/")
                val keyStr = "doc:$name:${escapeKeyPart(id)}"
                val keyBytes = keyStr.toByteArray(Charsets.UTF_8)
                db.engine.writeBatchDirect(listOf(keyBytes to com.pankaj.koredb.engine.KoreDB.TOMBSTONE))
                db.invalidateCachedDocuments(setOf(keyStr))
                writeJson(out, 200, "OK", buildJsonObject {
                    put("ok", true)
                    put("collection", name)
                    put("id", id)
                })
            }

            action == "bm25" && req.method == "GET" -> {
                val q = req.query["q"] ?: ""
                val limit = (req.query["limit"]?.toIntOrNull() ?: 20).coerceIn(1, 200)
                val fts = db.getRegisteredCollections().values.firstOrNull { it.name == name }?.ftsIndex
                    ?: FtsIndex(name, db.engine)
                val hits = fts.search(q, limit)
                val resultsArr = buildJsonArray {
                    for ((id, score) in hits) {
                        val raw = db.engine.getRaw("doc:$name:${escapeKeyPart(id)}".toByteArray(Charsets.UTF_8))
                        val (format, preview) = if (raw != null) formatValue(raw) else ("missing" to "")
                        add(buildJsonObject {
                            put("id", id)
                            put("score", score.toDouble())
                            put("format", format)
                            put("value", preview)
                        })
                    }
                }
                writeJson(out, 200, "OK", buildJsonObject {
                    put("collection", name)
                    put("query", q)
                    put("results", resultsArr)
                })
            }

            else -> writeJson(out, 405, "Method Not Allowed", buildJsonObject { put("error", "Unsupported method/route") })
        }
    }

    private fun handleVectors(out: OutputStream) {
        val vecs = db.getRegisteredVectorCollections()
        val arr = buildJsonArray {
            for ((_, col) in vecs) {
                val s = col.stats()
                add(buildJsonObject {
                    put("name", col.name)
                    put("dimensions", col.dimensions)
                    put("metric", col.metric.name)
                    put("size", col.size())
                    put("stats", buildJsonObject {
                        put("totalNodes", s.totalNodes)
                        put("deletedNodes", s.deletedNodes)
                        put("totalEdges", s.totalEdges)
                        put("avgEdgesPerNode", s.avgEdgesPerNode.toDouble())
                        put("maxEdgesOnNode", s.maxEdgesOnNode)
                        put("levels", s.levels)
                        put("quantized", s.quantized)
                    })
                })
            }
        }
        writeJson(out, 200, "OK", buildJsonObject { put("vectors", arr) })
    }

    private fun handleGraph(req: HttpRequest, out: OutputStream) {
        val limit = (req.query["limit"]?.toIntOrNull() ?: 40).coerceIn(1, 200)
        val labelFilter = req.query["label"]?.takeIf { it.isNotEmpty() }
        val graph = db.graph()

        val nodeIds: List<String> = if (labelFilter != null) {
            graph.getNodesByLabel(labelFilter).take(limit).map { it.id }
        } else {
            val prefix = "g:v:".toByteArray(Charsets.UTF_8)
            db.engine.getKeysByPrefixRaw(prefix, limit = limit).map { k ->
                String(k, prefix.size, k.size - prefix.size, Charsets.UTF_8)
            }
        }

        val nodeSet = nodeIds.toHashSet()
        val nodesArr = buildJsonArray {
            for (id in nodeIds) {
                val node = graph.getNode(id) ?: continue
                add(buildJsonObject {
                    put("id", node.id)
                    put("labels", buildJsonArray { node.labels.forEach { add(kotlinx.serialization.json.JsonPrimitive(it)) } })
                    put("properties", buildJsonObject {
                        node.properties.forEach { (k, v) -> put(k, v) }
                    })
                })
            }
        }

        val edgesArr = buildJsonArray {
            for (id in nodeIds) {
                for (edge in graph.getAllOutboundEdges(id)) {
                    if (edge.targetId !in nodeSet) continue
                    add(buildJsonObject {
                        put("source", edge.sourceId)
                        put("target", edge.targetId)
                        put("type", edge.type)
                    })
                }
            }
        }

        val mermaid = GraphExport.toMermaid(graph, nodeIds)
        writeJson(out, 200, "OK", buildJsonObject {
            put("nodes", nodesArr)
            put("edges", edgesArr)
            put("mermaid", mermaid)
        })
    }

    private fun handleKv(req: HttpRequest, out: OutputStream) {
        val prefixStr = req.query["prefix"] ?: ""
        val limit = (req.query["limit"]?.toIntOrNull() ?: 50).coerceIn(1, 500)
        val offset = (req.query["offset"]?.toIntOrNull() ?: 0).coerceAtLeast(0)
        val pairs = db.engine.getByPrefixWithKeysRaw(prefixStr.toByteArray(Charsets.UTF_8), limit = limit, offset = offset)

        val arr = buildJsonArray {
            for ((k, v) in pairs) {
                val (_, preview) = formatValue(v)
                add(buildJsonObject {
                    put("key", String(k, Charsets.UTF_8))
                    put("sizeBytes", v.size)
                    put("preview", if (preview.length > 256) preview.substring(0, 256) + "..." else preview)
                })
            }
        }
        writeJson(out, 200, "OK", buildJsonObject {
            put("prefix", prefixStr)
            put("offset", offset)
            put("limit", limit)
            put("entries", arr)
        })
    }

    private fun handleIntegrity(out: OutputStream) {
        val report = db.verifyIntegrity()
        writeJson(out, 200, "OK", buildJsonObject {
            put("isHealthy", report.isHealthy)
            put("sstablesChecked", report.sstablesChecked)
            put("totalKeysChecked", report.totalKeysChecked)
            put("durationMs", report.durationMs)
            put("issues", buildJsonArray { report.issues.forEach { add(kotlinx.serialization.json.JsonPrimitive(it)) } })
        })
    }

    private fun handleAction(req: HttpRequest, action: String, out: OutputStream) {
        if (req.method != "POST") {
            writeJson(out, 405, "Method Not Allowed", buildJsonObject { put("error", "Use POST") })
            return
        }
        if (rejectIfReadOnly(out)) return
        when (action) {
            "compact" -> {
                db.compact()
                writeJson(out, 200, "OK", buildJsonObject { put("ok", true); put("action", "compact") })
            }
            "flush" -> {
                db.engine.flushHardware()
                writeJson(out, 200, "OK", buildJsonObject { put("ok", true); put("action", "flush") })
            }
            "trim-memory" -> {
                db.trimMemory(aggressive = true)
                writeJson(out, 200, "OK", buildJsonObject { put("ok", true); put("action", "trim-memory") })
            }
            else -> writeJson(out, 404, "Not Found", buildJsonObject { put("error", "Unknown action: $action") })
        }
    }

    private fun rejectIfReadOnly(out: OutputStream): Boolean {
        if (!readOnly) return false
        writeJson(out, 403, "Forbidden", buildJsonObject { put("error", "Inspector is running in read-only mode") })
        return true
    }

    private fun formatValue(bytes: ByteArray): Pair<String, String> {
        if (bytes.isEmpty()) return "empty" to ""
        val printable = isLikelyUtf8Text(bytes)
        return if (printable) {
            val text = String(bytes, Charsets.UTF_8)
            val trimmed = text.trimStart()
            val fmt = if (trimmed.startsWith("{") || trimmed.startsWith("[")) "json" else "text"
            fmt to text
        } else {
            val maxBytes = minOf(bytes.size, 64)
            val hex = StringBuilder(maxBytes * 3)
            for (i in 0 until maxBytes) {
                hex.append(String.format("%02x ", bytes[i]))
            }
            if (bytes.size > maxBytes) hex.append("...")
            "binary" to hex.toString().trim()
        }
    }

    private fun isLikelyUtf8Text(bytes: ByteArray): Boolean {
        val sample = minOf(bytes.size, 256)
        var nonPrintable = 0
        for (i in 0 until sample) {
            val b = bytes[i].toInt() and 0xFF
            if (b == 0 || (b < 0x20 && b != 0x09 && b != 0x0A && b != 0x0D)) {
                nonPrintable++
            }
        }
        return nonPrintable == 0
    }

    private fun escapeKeyPart(value: String): String =
        if (value.indexOf('%') == -1 && value.indexOf(':') == -1) value
        else value.replace("%", "%25").replace(":", "%3A")

    private fun unescapeKeyPart(value: String): String =
        if (value.indexOf('%') == -1) value
        else value.replace("%3A", ":").replace("%25", "%")

    private fun urlDecode(s: String): String =
        try { URLDecoder.decode(s, Charsets.UTF_8.name()) } catch (_: Exception) { s }

    private fun urlDecodePath(s: String): String =
        try { URLDecoder.decode(s.replace("+", "%2B"), Charsets.UTF_8.name()) } catch (_: Exception) { s }

    private fun writeJson(out: OutputStream, status: Int, reason: String, json: JsonObject) {
        writeResponse(out, status, reason, "application/json; charset=utf-8", json.toString().toByteArray(Charsets.UTF_8))
    }

    private fun writeResponse(out: OutputStream, status: Int, reason: String, contentType: String, body: ByteArray) {
        val header = buildString {
            append("HTTP/1.1 ").append(status).append(' ').append(reason).append("\r\n")
            append("Content-Type: ").append(contentType).append("\r\n")
            append("Content-Length: ").append(body.size).append("\r\n")
            append("Cache-Control: no-store\r\n")
            append("X-Content-Type-Options: nosniff\r\n")
            append("Connection: close\r\n\r\n")
        }
        out.write(header.toByteArray(Charsets.ISO_8859_1))
        out.write(body)
        out.flush()
    }

    companion object {
        private const val WORKER_THREADS = 4
        private const val SOCKET_TIMEOUT_MS = 5_000
        private const val MAX_HEADER_BYTES = 32 * 1024
        private const val MAX_BODY_BYTES = 1_048_576
        private const val MAX_DISCOVERY_KEYS = 50_000
    }
}
