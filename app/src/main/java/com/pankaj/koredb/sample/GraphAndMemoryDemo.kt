package com.pankaj.koredb.sample

import com.pankaj.koredb.db.KoreDatabase
import com.pankaj.koredb.graph.Edge
import com.pankaj.koredb.graph.GraphExport
import com.pankaj.koredb.graph.Node
import com.pankaj.koredb.graph.algo.GraphAlgorithms
import com.pankaj.koredb.memory.InvariantPriority

/**
 * Showcases Pillar 3: Property Graph + algorithms (Dijkstra, PageRank, Louvain, Mermaid export)
 * AND the 4-layer Cognitive Memory Pyramid (L0 LZ4 evidence, L1 bi-temporal facts, L2 clusters, L3 persona).
 */
object GraphAndMemoryDemo {

    suspend fun run(db: KoreDatabase): DemoExecutionResult {
        val start = System.currentTimeMillis()
        val graph = db.graph()

        val nodes = listOf(
            Node("u_alice", labels = setOf("User"), properties = mapOf("name" to "Alice")),
            Node("u_bob", labels = setOf("User"), properties = mapOf("name" to "Bob")),
            Node("u_carol", labels = setOf("User"), properties = mapOf("name" to "Carol")),
            Node("u_dave", labels = setOf("User"), properties = mapOf("name" to "Dave"))
        )
        graph.putNodes(nodes)
        graph.putEdges(
            listOf(
                Edge("u_alice", "u_bob", "KNOWS", mapOf("weight" to "1.0")),
                Edge("u_bob", "u_carol", "KNOWS", mapOf("weight" to "2.0")),
                Edge("u_carol", "u_dave", "KNOWS", mapOf("weight" to "1.0")),
                Edge("u_alice", "u_carol", "KNOWS", mapOf("weight" to "5.0"))
            )
        )

        val nodeIds = nodes.map { it.id }
        val shortest = GraphAlgorithms.shortestPathDijkstra(graph, "u_alice", "u_dave", "KNOWS")
        val pageRank = GraphAlgorithms.pageRank(graph, nodeIds, "KNOWS")
        val communities = GraphAlgorithms.detectCommunities(graph, nodeIds, "KNOWS")
        val mermaid = GraphExport.toMermaid(graph, nodeIds, edgeType = "KNOWS", groupBySubgraphs = false)

        // 4-Layer Cognitive Memory Pyramid
        val pyramid = db.memoryPyramid("showcase_agent")
        val evId = pyramid.recordEvidence(
            content = "Debug session log: Android app switched storage engine to KoreDB PeriodicSync(100ms) with FileChannel fallback.",
            sourceUri = "local://session/debug_42"
        )
        pyramid.setPersona(
            name = "KoreAssistant",
            traits = listOf("concise", "local-first", "privacy-focused"),
            bio = "On-device engineering assistant powered by KoreDB."
        )
        val f1 = pyramid.addFact(
            text = "User prefers PeriodicSync durability policy",
            evidenceIds = listOf(evId),
            subject = "user",
            predicate = "durability_policy",
            `object` = "PeriodicSync",
            factId = "fact_dur_v1"
        )
        pyramid.addFact(
            text = "User upgraded durability policy to SyncAlways",
            evidenceIds = listOf(evId),
            subject = "user",
            predicate = "durability_policy",
            `object` = "SyncAlways",
            factId = "fact_dur_v2",
            detectContradictions = true
        )
        pyramid.addInvariant(
            statement = "Never store plaintext secrets without AES-256-GCM",
            priority = InvariantPriority.CRITICAL,
            governedNodeIds = listOf(f1),
            invariantId = "inv_crypto"
        )
        val clusters = pyramid.clusterScenarios(iterations = 5)
        val reportPreview = db.memoryInspector(pyramid).generateMarkdownReport(includeMermaid = false, maxFacts = 5)
            .lines().take(6).joinToString(" | ")

        val elapsed = System.currentTimeMillis() - start
        val lines = buildList {
            add("Dijkstra u_alice -> u_dave: ${shortest?.joinToString(" -> ") ?: "none"}")
            add("PageRank: " + pageRank.entries.sortedByDescending { it.value }.joinToString { "${it.key}=${"%.2f".format(it.value)}" })
            add("Communities detected: ${communities.values.distinct().size}")
            add("Mermaid snippet (${mermaid.lines().size} lines): ${mermaid.lines().take(3).joinToString(" ; ")}")
            add("Memory Pyramid: L0 ev=$evId | L2 clusters=${clusters.size}")
            add("Inspector mirror: $reportPreview")
        }
        return DemoExecutionResult(
            title = "Property Graph & Cognitive Memory",
            durationMs = elapsed,
            summary = "Ran Dijkstra/PageRank/Louvain, Mermaid export & L0-L3 bi-temporal memory pyramid.",
            lines = lines
        )
    }
}
