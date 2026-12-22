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
import com.pankaj.koredb.graph.Edge
import com.pankaj.koredb.graph.Node
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.junit.After
import org.junit.Assert.*
import org.junit.Before
import org.junit.Test
import java.io.File
import java.net.HttpURLConnection
import java.net.URL
import java.util.UUID

class KoreInspectorServerTest {

    private lateinit var testDir: File
    private lateinit var db: KoreDatabase

    @Serializable
    data class Note(val id: String, val title: String, val body: String)

    @Before
    fun setUp() {
        testDir = File("build/tmp/test_inspector_${UUID.randomUUID()}").apply { mkdirs() }
        db = KoreDatabase(testDir)
    }

    @After
    fun tearDown() {
        db.close()
        testDir.deleteRecursively()
    }

    private fun request(port: Int, method: String, path: String, body: String? = null): Pair<Int, String> {
        val conn = URL("http://127.0.0.1:$port$path").openConnection() as HttpURLConnection
        conn.requestMethod = method
        conn.connectTimeout = 3000
        conn.readTimeout = 5000
        if (body != null) {
            conn.doOutput = true
            conn.setRequestProperty("Content-Type", "application/json")
            conn.outputStream.use { it.write(body.toByteArray(Charsets.UTF_8)) }
        }
        val code = conn.responseCode
        val stream = if (code in 200..299) conn.inputStream else conn.errorStream
        val text = stream?.bufferedReader(Charsets.UTF_8)?.use { it.readText() } ?: ""
        conn.disconnect()
        return code to text
    }

    @Test
    fun testAllInspectorEndpointsEndToEnd() = runBlocking {
        val notes = db.collection<Note>("notes")
        notes.searchableFields({ it.title }, { it.body })
        notes.insert("n1", Note("n1", "Alpha", "kotlin coroutines"))
        notes.insert("n2", Note("n2", "Beta", "android compose"))
        notes.insert("n3", Note("n3", "Gamma", "lsm tree storage"))

        val vectors = db.vectorCollection("embeddings") { dimensions = 4 }
        vectors.insert("v1", floatArrayOf(1f, 0f, 0f, 0f))
        vectors.waitForIndexing()

        val graph = db.graph()
        graph.putNode(Node("u1", labels = setOf("User"), properties = mapOf("name" to "Alice")))
        graph.putNode(Node("u2", labels = setOf("User"), properties = mapOf("name" to "Bob")))
        graph.putEdge(Edge("u1", "u2", "FOLLOWS"))

        val server = db.startInspector(port = 0, readOnly = false)
        try {
            assertTrue(server.isRunning)
            val port = server.boundPort
            assertTrue(port > 0)

            // 1. HTML SPA
            val (htmlCode, html) = request(port, "GET", "/")
            assertEquals(200, htmlCode)
            assertTrue(html.contains("KoreDB Live Inspector"))

            // 2. Overview telemetry
            val (ovCode, ovBody) = request(port, "GET", "/api/overview")
            assertEquals(200, ovCode)
            val ovJson = Json.parseToJsonElement(ovBody).jsonObject
            assertEquals("false", ovJson["readOnly"]!!.jsonPrimitive.content)
            assertTrue(ovJson["metrics"]!!.jsonObject["writeCount"]!!.jsonPrimitive.content.toLong() > 0L)

            // 3. Collections list & pagination
            val (colCode, colBody) = request(port, "GET", "/api/collections")
            assertEquals(200, colCode)
            assertTrue(colBody.contains("notes"))

            val (docsCode, docsBody) = request(port, "GET", "/api/collections/notes/docs?limit=2&offset=1")
            assertEquals(200, docsCode)
            val docsArr = Json.parseToJsonElement(docsBody).jsonObject["docs"]!!.jsonArray
            assertEquals(2, docsArr.size)
            assertEquals("n2", docsArr[0].jsonObject["id"]!!.jsonPrimitive.content)
            assertEquals("n3", docsArr[1].jsonObject["id"]!!.jsonPrimitive.content)

            // 4. PUT edit invalidates collection cache
            val updatedJson = """{"id":"n1","title":"AlphaUpdated","body":"kotlin coroutines"}"""
            val (putCode, _) = request(port, "PUT", "/api/collections/notes/docs/n1", updatedJson)
            assertEquals(200, putCode)
            assertEquals("AlphaUpdated", notes.getById("n1")?.title)

            // 5. BM25 search
            val (bmCode, bmBody) = request(port, "GET", "/api/collections/notes/bm25?q=coroutines&limit=5")
            assertEquals(200, bmCode)
            val bmResults = Json.parseToJsonElement(bmBody).jsonObject["results"]!!.jsonArray
            assertEquals(1, bmResults.size)
            assertEquals("n1", bmResults[0].jsonObject["id"]!!.jsonPrimitive.content)

            // 6. DELETE document invalidates cache
            val (delCode, _) = request(port, "DELETE", "/api/collections/notes/docs/n3")
            assertEquals(200, delCode)
            assertNull(notes.getById("n3"))

            // 7. Vectors
            val (vecCode, vecBody) = request(port, "GET", "/api/vectors")
            assertEquals(200, vecCode)
            val vecArr = Json.parseToJsonElement(vecBody).jsonObject["vectors"]!!.jsonArray
            assertEquals(1, vecArr.size)
            assertEquals("embeddings", vecArr[0].jsonObject["name"]!!.jsonPrimitive.content)

            // 8. Graph + Mermaid
            val (gCode, gBody) = request(port, "GET", "/api/graph?limit=10")
            assertEquals(200, gCode)
            val gObj = Json.parseToJsonElement(gBody).jsonObject
            assertEquals(2, gObj["nodes"]!!.jsonArray.size)
            assertEquals(1, gObj["edges"]!!.jsonArray.size)
            assertTrue(gObj["mermaid"]!!.jsonPrimitive.content.contains("FOLLOWS"))

            // 9. Raw KV scan
            val (kvCode, kvBody) = request(port, "GET", "/api/kv?prefix=doc:notes:&limit=5")
            assertEquals(200, kvCode)
            assertEquals(2, Json.parseToJsonElement(kvBody).jsonObject["entries"]!!.jsonArray.size)

            // 10. Integrity & maintenance actions
            val (intCode, intBody) = request(port, "GET", "/api/integrity")
            assertEquals(200, intCode)
            assertEquals("true", Json.parseToJsonElement(intBody).jsonObject["isHealthy"]!!.jsonPrimitive.content)

            assertEquals(200, request(port, "POST", "/api/actions/flush").first)
            assertEquals(200, request(port, "POST", "/api/actions/compact").first)
            assertEquals(200, request(port, "POST", "/api/actions/trim-memory").first)
        } finally {
            server.stop()
            assertFalse(server.isRunning)
        }
    }

    @Test
    fun testReadOnlyInspectorRejectsMutationsAndStopsOnDbClose() = runBlocking {
        val notes = db.collection<Note>("notes")
        notes.insert("n1", Note("n1", "Safe", "unchanged"))

        val server = db.startInspector(port = 0, readOnly = true)
        val port = server.boundPort
        assertTrue(server.isRunning)

        assertEquals(403, request(port, "PUT", "/api/collections/notes/docs/n1", """{"id":"n1","title":"X","body":"Y"}""").first)
        assertEquals(403, request(port, "DELETE", "/api/collections/notes/docs/n1").first)
        assertEquals(403, request(port, "POST", "/api/actions/compact").first)
        assertEquals(403, request(port, "POST", "/api/actions/flush").first)
        assertEquals(403, request(port, "POST", "/api/actions/trim-memory").first)

        // Safe value untouched
        assertEquals("Safe", notes.getById("n1")?.title)

        // db.close() auto-stops server
        db.close()
        assertFalse(server.isRunning)
    }
}
