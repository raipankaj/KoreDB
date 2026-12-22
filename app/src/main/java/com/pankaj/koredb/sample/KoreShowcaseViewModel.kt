package com.pankaj.koredb.sample

import android.app.Application
import androidx.lifecycle.AndroidViewModel
import androidx.lifecycle.viewModelScope
import com.pankaj.koredb.MyApplication
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch

data class ShowcaseUiState(
    val selectedTab: FeatureTab = FeatureTab.DOCUMENTS,
    val isRunning: Boolean = false,
    val resultsByTab: Map<FeatureTab, DemoExecutionResult> = emptyMap(),
    val searchQuery: String = "",
    val searchResults: List<Pair<Product, Float>> = emptyList(),
    val inspectorRunning: Boolean = false,
    val inspectorPort: Int? = null,
    val statusMessage: String = "Tap Run Demo or Run All to explore KoreDB 1.0",
    val metricsSummary: String = ""
)

class KoreShowcaseViewModel(application: Application) : AndroidViewModel(application) {

    private val app = application as MyApplication
    private val db = app.database

    private val _uiState = MutableStateFlow(
        ShowcaseUiState(
            inspectorRunning = app.inspectorServer?.isRunning == true,
            inspectorPort = app.inspectorServer?.boundPort?.takeIf { it > 0 }
        )
    )
    val uiState: StateFlow<ShowcaseUiState> = _uiState.asStateFlow()

    init {
        refreshMetrics()
    }

    fun selectTab(tab: FeatureTab) {
        _uiState.update { it.copy(selectedTab = tab) }
    }

    fun runDemo(tab: FeatureTab) {
        if (_uiState.value.isRunning) return
        viewModelScope.launch(Dispatchers.IO) {
            _uiState.update { it.copy(isRunning = true, statusMessage = "Running ${tab.label} demo...") }
            val result = try {
                executeDemo(tab)
            } catch (e: Exception) {
                DemoExecutionResult(
                    title = "${tab.label} Error",
                    durationMs = 0L,
                    summary = e.message ?: e::class.java.simpleName,
                    lines = listOf("Check Logcat for full stack trace.")
                )
            }
            _uiState.update { state ->
                state.copy(
                    isRunning = false,
                    resultsByTab = state.resultsByTab + (tab to result),
                    statusMessage = "${result.title} completed in ${result.durationMs} ms"
                )
            }
            refreshMetrics()
        }
    }

    fun runAllDemos() {
        if (_uiState.value.isRunning) return
        viewModelScope.launch(Dispatchers.IO) {
            _uiState.update { it.copy(isRunning = true, statusMessage = "Running all feature demos...") }
            val updated = _uiState.value.resultsByTab.toMutableMap()
            for (tab in FeatureTab.entries) {
                updated[tab] = try {
                    executeDemo(tab)
                } catch (e: Exception) {
                    DemoExecutionResult(tab.label, 0L, e.message ?: "Error", emptyList())
                }
            }
            val totalMs = updated.values.sumOf { it.durationMs }
            _uiState.update {
                it.copy(
                    isRunning = false,
                    resultsByTab = updated,
                    statusMessage = "All ${FeatureTab.entries.size} demos finished in $totalMs ms"
                )
            }
            refreshMetrics()
        }
    }

    fun updateSearchQuery(query: String) {
        _uiState.update { it.copy(searchQuery = query) }
        viewModelScope.launch(Dispatchers.IO) {
            val hits = runCatching { DocumentAndSearchDemo.searchProducts(db, query) }.getOrDefault(emptyList())
            _uiState.update { it.copy(searchResults = hits) }
        }
    }

    fun runCompact() {
        viewModelScope.launch(Dispatchers.IO) {
            val start = System.currentTimeMillis()
            db.compact()
            val ms = System.currentTimeMillis() - start
            _uiState.update { it.copy(statusMessage = "Compaction completed in $ms ms") }
            refreshMetrics()
        }
    }

    fun runTrimMemory() {
        viewModelScope.launch(Dispatchers.IO) {
            db.trimMemory(aggressive = true)
            _uiState.update { it.copy(statusMessage = "All block, doc, FTS & vector caches trimmed") }
            refreshMetrics()
        }
    }

    fun toggleInspector() {
        val current = app.inspectorServer
        if (current != null && current.isRunning) {
            current.stop()
            app.inspectorServer = null
            _uiState.update {
                it.copy(
                    inspectorRunning = false,
                    inspectorPort = null,
                    statusMessage = "KoreInspectorServer stopped"
                )
            }
        } else {
            val started = runCatching {
                db.startInspector(port = 8787, readOnly = false)
            }.getOrNull()
            app.inspectorServer = started
            _uiState.update {
                it.copy(
                    inspectorRunning = started?.isRunning == true,
                    inspectorPort = started?.boundPort,
                    statusMessage = if (started != null) "Inspector live on 127.0.0.1:${started.boundPort}"
                    else "Failed to start inspector (port busy?)"
                )
            }
        }
    }

    fun resetSampleData() {
        viewModelScope.launch(Dispatchers.IO) {
            db.deleteAllRaw()
            _uiState.update {
                it.copy(
                    resultsByTab = emptyMap(),
                    searchResults = emptyList(),
                    searchQuery = "",
                    statusMessage = "Database cleared"
                )
            }
            refreshMetrics()
        }
    }

    private suspend fun executeDemo(tab: FeatureTab): DemoExecutionResult = when (tab) {
        FeatureTab.DOCUMENTS -> DocumentAndSearchDemo.run(db)
        FeatureTab.REPORTING -> ReportingAndJoinsDemo.run(db)
        FeatureTab.MVCC -> MvccTransactionDemo.run(db)
        FeatureTab.VECTORS -> VectorAndHybridRagDemo.run(db)
        FeatureTab.GRAPH_MEMORY -> GraphAndMemoryDemo.run(db)
        FeatureTab.ENGINE -> EnterpriseAndInspectorDemo.run(app, db, _uiState.value.inspectorPort)
    }

    private fun refreshMetrics() {
        val m = db.getMetrics()
        val summary = "R:${m.readCount}  W:${m.writeCount}  Sync:${m.walSyncCount}  SST:${m.activeSSTables}"
        _uiState.update { it.copy(metricsSummary = summary) }
    }
}
