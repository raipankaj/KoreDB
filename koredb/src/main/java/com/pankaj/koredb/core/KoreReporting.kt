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

package com.pankaj.koredb.core

import java.util.ArrayDeque
import java.util.Arrays
import java.util.PriorityQueue
import kotlin.math.ceil
import kotlin.math.floor
import kotlin.math.sqrt

internal fun formatPercentileKey(alias: String, percentile: Double): String {
    val label = if (percentile % 1.0 == 0.0) percentile.toInt().toString() else percentile.toString()
    return "p$label($alias)"
}

/**
 * Memory-efficient growable primitive [DoubleArray] buffer allocated only when
 * median or percentile aggregations are requested.
 */
internal class PrimitiveDoubleBuffer(initialCapacity: Int = 16) {
    var data = DoubleArray(initialCapacity)
        private set
    var size = 0
        private set

    fun add(value: Double) {
        if (size == data.size) {
            data = data.copyOf(data.size * 2)
        }
        data[size++] = value
    }

    fun sortAndComputePercentile(percentile: Double): Double {
        if (size == 0) return Double.NaN
        if (size == 1) return data[0]
        Arrays.sort(data, 0, size)
        return interpolateSorted(data, size, percentile)
    }

    companion object {
        fun interpolateSorted(sorted: DoubleArray, size: Int, percentile: Double): Double {
            if (size == 0) return Double.NaN
            if (size == 1) return sorted[0]
            val p = percentile.coerceIn(0.0, 100.0) / 100.0
            val rank = p * (size - 1)
            val lo = floor(rank).toInt()
            val hi = ceil(rank).toInt()
            if (lo == hi) return sorted[lo]
            val weight = rank - lo
            return sorted[lo] + weight * (sorted[hi] - sorted[lo])
        }
    }
}

/**
 * Single-pass streaming numeric accumulator using Welford's online algorithm for variance/stdDev.
 * Only allocates a [PrimitiveDoubleBuffer] if median or percentiles are explicitly requested.
 */
internal class NumericStatsAccumulator(trackSamples: Boolean) {
    var count: Long = 0L
        private set
    var sum: Double = 0.0
        private set
    var min: Double = Double.POSITIVE_INFINITY
        private set
    var max: Double = Double.NEGATIVE_INFINITY
        private set
    private var mean: Double = 0.0
    private var m2: Double = 0.0
    private val samples: PrimitiveDoubleBuffer? = if (trackSamples) PrimitiveDoubleBuffer() else null
    private var samplesSorted = false

    fun add(value: Double) {
        if (value.isNaN()) return
        count++
        sum += value
        if (value < min) min = value
        if (value > max) max = value

        // Welford's numerically stable online variance
        val delta = value - mean
        mean += delta / count
        val delta2 = value - mean
        m2 += delta * delta2

        if (samples != null) {
            samples.add(value)
            samplesSorted = false
        }
    }

    val avg: Double get() = if (count == 0L) 0.0 else sum / count

    val stdDev: Double
        get() = if (count < 2L) 0.0 else sqrt((m2 / count).coerceAtLeast(0.0))

    fun percentile(p: Double): Double {
        val buf = samples ?: return Double.NaN
        if (buf.size == 0) return Double.NaN
        if (!samplesSorted) {
            Arrays.sort(buf.data, 0, buf.size)
            samplesSorted = true
        }
        return PrimitiveDoubleBuffer.interpolateSorted(buf.data, buf.size, p)
    }
}

/**
 * Compiled specification of numeric and distinct aggregations for a reporting query.
 */
class ReportAggregationSpec<T> internal constructor(
    internal val includeCount: Boolean,
    internal val numericMetrics: List<NumericMetricSpec<T>>,
    internal val distinctMetrics: List<DistinctMetricSpec<T>>
) {
    internal data class NumericMetricSpec<T>(
        val key: String,
        val kind: Kind,
        val percentile: Double = 0.0,
        val extractor: (T) -> Double?
    ) {
        enum class Kind { SUM, AVG, MIN, MAX, STD_DEV, MEDIAN, PERCENTILE }
    }

    internal data class DistinctMetricSpec<T>(
        val alias: String,
        val extractor: (T) -> Any?
    )

    internal val metricNeedsSamplesByExtractor: BooleanArray = BooleanArray(numericMetrics.size) { i ->
        val kind = numericMetrics[i].kind
        kind == NumericMetricSpec.Kind.MEDIAN || kind == NumericMetricSpec.Kind.PERCENTILE
    }
}

/**
 * Fluent builder for single-pass reporting aggregations across documents or joined rows.
 */
class ReportAggregationBuilder<T> {
    private var includeCount = true
    private val numericMetrics = mutableListOf<ReportAggregationSpec.NumericMetricSpec<T>>()
    private val distinctMetrics = mutableListOf<ReportAggregationSpec.DistinctMetricSpec<T>>()

    fun count() {
        includeCount = true
    }

    fun countDistinct(alias: String, extractor: (T) -> Any?) {
        distinctMetrics.add(ReportAggregationSpec.DistinctMetricSpec(alias, extractor))
    }

    fun sum(alias: String, extractor: (T) -> Double) {
        numericMetrics.add(
            ReportAggregationSpec.NumericMetricSpec(
                key = "sum($alias)",
                kind = ReportAggregationSpec.NumericMetricSpec.Kind.SUM,
                extractor = extractor
            )
        )
    }

    fun avg(alias: String, extractor: (T) -> Double) {
        numericMetrics.add(
            ReportAggregationSpec.NumericMetricSpec(
                key = "avg($alias)",
                kind = ReportAggregationSpec.NumericMetricSpec.Kind.AVG,
                extractor = extractor
            )
        )
    }

    fun min(alias: String, extractor: (T) -> Double) {
        numericMetrics.add(
            ReportAggregationSpec.NumericMetricSpec(
                key = "min($alias)",
                kind = ReportAggregationSpec.NumericMetricSpec.Kind.MIN,
                extractor = extractor
            )
        )
    }

    fun max(alias: String, extractor: (T) -> Double) {
        numericMetrics.add(
            ReportAggregationSpec.NumericMetricSpec(
                key = "max($alias)",
                kind = ReportAggregationSpec.NumericMetricSpec.Kind.MAX,
                extractor = extractor
            )
        )
    }

    fun stdDev(alias: String, extractor: (T) -> Double) {
        numericMetrics.add(
            ReportAggregationSpec.NumericMetricSpec(
                key = "stdDev($alias)",
                kind = ReportAggregationSpec.NumericMetricSpec.Kind.STD_DEV,
                extractor = extractor
            )
        )
    }

    fun median(alias: String, extractor: (T) -> Double) {
        numericMetrics.add(
            ReportAggregationSpec.NumericMetricSpec(
                key = "median($alias)",
                kind = ReportAggregationSpec.NumericMetricSpec.Kind.MEDIAN,
                percentile = 50.0,
                extractor = extractor
            )
        )
    }

    fun percentile(alias: String, percentile: Double, extractor: (T) -> Double) {
        require(percentile in 0.0..100.0) { "Percentile must be in 0.0..100.0, got $percentile" }
        numericMetrics.add(
            ReportAggregationSpec.NumericMetricSpec(
                key = formatPercentileKey(alias, percentile),
                kind = ReportAggregationSpec.NumericMetricSpec.Kind.PERCENTILE,
                percentile = percentile,
                extractor = extractor
            )
        )
    }

    internal fun build(): ReportAggregationSpec<T> =
        ReportAggregationSpec(includeCount, numericMetrics.toList(), distinctMetrics.toList())
}

/**
 * Per-group streaming accumulator holding only the structures required by [spec].
 */
internal class GroupAccumulator<T>(private val spec: ReportAggregationSpec<T>) {
    var count: Long = 0L
        private set
    private val numericAccs = Array(spec.numericMetrics.size) { i ->
        NumericStatsAccumulator(spec.metricNeedsSamplesByExtractor[i])
    }
    private val distinctSets = Array(spec.distinctMetrics.size) { HashSet<Any?>() }

    fun accept(item: T) {
        count++
        for (i in spec.numericMetrics.indices) {
            val v = spec.numericMetrics[i].extractor(item) ?: continue
            numericAccs[i].add(v)
        }
        for (i in spec.distinctMetrics.indices) {
            val v = spec.distinctMetrics[i].extractor(item)
            if (v != null) distinctSets[i].add(v)
        }
    }

    fun <K> finish(key: K): GroupReportRow<K> {
        val metrics = LinkedHashMap<String, Double>(spec.numericMetrics.size)
        for (i in spec.numericMetrics.indices) {
            val metric = spec.numericMetrics[i]
            val acc = numericAccs[i]
            if (acc.count == 0L) continue
            metrics[metric.key] = when (metric.kind) {
                ReportAggregationSpec.NumericMetricSpec.Kind.SUM -> acc.sum
                ReportAggregationSpec.NumericMetricSpec.Kind.AVG -> acc.avg
                ReportAggregationSpec.NumericMetricSpec.Kind.MIN -> acc.min
                ReportAggregationSpec.NumericMetricSpec.Kind.MAX -> acc.max
                ReportAggregationSpec.NumericMetricSpec.Kind.STD_DEV -> acc.stdDev
                ReportAggregationSpec.NumericMetricSpec.Kind.MEDIAN -> acc.percentile(50.0)
                ReportAggregationSpec.NumericMetricSpec.Kind.PERCENTILE -> acc.percentile(metric.percentile)
            }
        }
        val distinctCounts = LinkedHashMap<String, Int>(spec.distinctMetrics.size)
        for (i in spec.distinctMetrics.indices) {
            distinctCounts[spec.distinctMetrics[i].alias] = distinctSets[i].size
        }
        return GroupReportRow(
            key = key,
            count = count,
            metrics = metrics,
            distinctCounts = distinctCounts
        )
    }
}

/**
 * Aggregated output row for a single group in a [GroupedReportQuery].
 */
data class GroupReportRow<K>(
    val key: K,
    val count: Long,
    val metrics: Map<String, Double>,
    val distinctCounts: Map<String, Int> = emptyMap()
) {
    fun getMetric(metricKey: String): Double? = metrics[metricKey]
    fun getSum(alias: String): Double? = metrics["sum($alias)"]
    fun getAvg(alias: String): Double? = metrics["avg($alias)"]
    fun getMin(alias: String): Double? = metrics["min($alias)"]
    fun getMax(alias: String): Double? = metrics["max($alias)"]
    fun getStdDev(alias: String): Double? = metrics["stdDev($alias)"]
    fun getMedian(alias: String): Double? = metrics["median($alias)"]
    fun getPercentile(alias: String, percentile: Double): Double? =
        metrics[formatPercentileKey(alias, percentile)]
    fun getCountDistinct(alias: String): Int = distinctCounts[alias] ?: 0
}

/**
 * Single-pass streaming `GROUP BY` + `HAVING` + sort/limit reporting query.
 */
class GroupedReportQuery<T, K> internal constructor(
    private val source: () -> Sequence<T>,
    private val keySelector: (T) -> K
) {
    private var aggSpec: ReportAggregationSpec<T> = ReportAggregationBuilder<T>().build()
    private val havingPredicates = mutableListOf<(GroupReportRow<K>) -> Boolean>()
    private var rowComparator: Comparator<GroupReportRow<K>>? = null
    private var offsetCount: Int = 0
    private var limitCount: Int? = null

    fun aggregate(block: ReportAggregationBuilder<T>.() -> Unit): GroupedReportQuery<T, K> {
        aggSpec = ReportAggregationBuilder<T>().apply(block).build()
        return this
    }

    fun having(predicate: (GroupReportRow<K>) -> Boolean): GroupedReportQuery<T, K> {
        havingPredicates.add(predicate)
        return this
    }

    fun sortByCount(descending: Boolean = true): GroupedReportQuery<T, K> {
        rowComparator = if (descending) {
            compareByDescending { it.count }
        } else {
            compareBy { it.count }
        }
        return this
    }

    fun sortByMetric(metricKey: String, descending: Boolean = true): GroupedReportQuery<T, K> {
        rowComparator = if (descending) {
            compareByDescending { it.metrics[metricKey] ?: Double.NEGATIVE_INFINITY }
        } else {
            compareBy { it.metrics[metricKey] ?: Double.POSITIVE_INFINITY }
        }
        return this
    }

    @Suppress("UNCHECKED_CAST")
    fun sortByKey(descending: Boolean = false): GroupedReportQuery<T, K> {
        rowComparator = Comparator { a, b ->
            val cmp = (a.key as Comparable<Any>).compareTo(b.key as Any)
            if (descending) -cmp else cmp
        }
        return this
    }

    fun offset(n: Int): GroupedReportQuery<T, K> {
        offsetCount = n.coerceAtLeast(0)
        return this
    }

    fun limit(n: Int): GroupedReportQuery<T, K> {
        limitCount = n
        return this
    }

    fun execute(): List<GroupReportRow<K>> {
        val groups = LinkedHashMap<K, GroupAccumulator<T>>()
        for (item in source()) {
            val k = keySelector(item)
            val acc = groups.getOrPut(k) { GroupAccumulator(aggSpec) }
            acc.accept(item)
        }

        val rows = ArrayList<GroupReportRow<K>>(groups.size)
        for ((k, acc) in groups) {
            val row = acc.finish(k)
            var passed = true
            for (pred in havingPredicates) {
                if (!pred(row)) {
                    passed = false
                    break
                }
            }
            if (passed) rows.add(row)
        }

        val cmp = rowComparator
        if (cmp != null) {
            rows.sortWith(cmp)
        }

        val from = offsetCount.coerceAtMost(rows.size)
        val to = if (limitCount != null) (from + limitCount!!.coerceAtLeast(0)).coerceAtMost(rows.size) else rows.size
        return if (from == 0 && to == rows.size) rows else rows.subList(from, to).toList()
    }
}

/**
 * Standard millisecond bucket durations for time-series reporting queries.
 */
object TimeBucket {
    const val MINUTE: Long = 60_000L
    const val HOUR: Long = 3_600_000L
    const val DAY: Long = 86_400_000L
    const val WEEK: Long = 7L * 86_400_000L
}

/**
 * Output row for a single chronological bucket in a [TimeSeriesReportQuery].
 */
data class TimeSeriesBucketRow(
    val bucketStartMs: Long,
    val bucketEndMs: Long,
    val count: Long,
    val metrics: Map<String, Double>,
    val distinctCounts: Map<String, Int> = emptyMap(),
    val windowMetrics: Map<String, Double> = emptyMap()
) {
    fun getSum(alias: String): Double? = metrics["sum($alias)"]
    fun getAvg(alias: String): Double? = metrics["avg($alias)"]
    fun getMin(alias: String): Double? = metrics["min($alias)"]
    fun getMax(alias: String): Double? = metrics["max($alias)"]
    fun getStdDev(alias: String): Double? = metrics["stdDev($alias)"]
    fun getMedian(alias: String): Double? = metrics["median($alias)"]
    fun getWindowMetric(alias: String): Double? = windowMetrics[alias]
}

/**
 * Single-pass chronological bucketing report with O(B) sliding-window enrichments
 * (running sum, moving average, period-over-period delta).
 */
class TimeSeriesReportQuery<T> internal constructor(
    private val source: () -> Sequence<T>,
    private val bucketMs: Long,
    private val timestampExtractor: (T) -> Long
) {
    init {
        require(bucketMs > 0L) { "bucketMs must be > 0, got $bucketMs" }
    }

    private sealed class WindowOp {
        abstract val sourceMetricKey: String
        abstract val alias: String

        class RunningSum(override val sourceMetricKey: String, override val alias: String) : WindowOp()
        class MovingAverage(
            override val sourceMetricKey: String,
            val windowSize: Int,
            override val alias: String
        ) : WindowOp()
        class Delta(override val sourceMetricKey: String, override val alias: String) : WindowOp()
    }

    private var aggSpec: ReportAggregationSpec<T> = ReportAggregationBuilder<T>().build()
    private val windowOps = mutableListOf<WindowOp>()

    fun aggregate(block: ReportAggregationBuilder<T>.() -> Unit): TimeSeriesReportQuery<T> {
        aggSpec = ReportAggregationBuilder<T>().apply(block).build()
        return this
    }

    fun runningSum(sourceMetricKey: String, alias: String = "running_$sourceMetricKey"): TimeSeriesReportQuery<T> {
        windowOps.add(WindowOp.RunningSum(sourceMetricKey, alias))
        return this
    }

    fun movingAverage(
        sourceMetricKey: String,
        windowSize: Int,
        alias: String = "ma${windowSize}_$sourceMetricKey"
    ): TimeSeriesReportQuery<T> {
        require(windowSize >= 1) { "windowSize must be >= 1, got $windowSize" }
        windowOps.add(WindowOp.MovingAverage(sourceMetricKey, windowSize, alias))
        return this
    }

    fun delta(sourceMetricKey: String, alias: String = "delta_$sourceMetricKey"): TimeSeriesReportQuery<T> {
        windowOps.add(WindowOp.Delta(sourceMetricKey, alias))
        return this
    }

    private fun resolveSourceValue(row: GroupReportRow<Long>, key: String): Double =
        if (key == "count") row.count.toDouble() else (row.metrics[key] ?: 0.0)

    fun execute(): List<TimeSeriesBucketRow> {
        val buckets = HashMap<Long, GroupAccumulator<T>>()
        for (item in source()) {
            val ts = timestampExtractor(item)
            val start = Math.floorDiv(ts, bucketMs) * bucketMs
            val acc = buckets.getOrPut(start) { GroupAccumulator(aggSpec) }
            acc.accept(item)
        }
        if (buckets.isEmpty()) return emptyList()

        val sortedKeys = buckets.keys.toLongArray()
        Arrays.sort(sortedKeys)

        val baseRows = sortedKeys.map { start -> buckets[start]!!.finish(start) }

        val runningTotals = DoubleArray(windowOps.size)
        val prevValues = DoubleArray(windowOps.size) { Double.NaN }
        val maQueues = Array(windowOps.size) { i ->
            val op = windowOps[i]
            if (op is WindowOp.MovingAverage) ArrayDeque<Double>(op.windowSize) else null
        }
        val maSums = DoubleArray(windowOps.size)

        val output = ArrayList<TimeSeriesBucketRow>(baseRows.size)
        for (row in baseRows) {
            val windowMap = if (windowOps.isEmpty()) {
                emptyMap()
            } else {
                LinkedHashMap<String, Double>(windowOps.size).also { map ->
                    for (i in windowOps.indices) {
                        val op = windowOps[i]
                        val v = resolveSourceValue(row, op.sourceMetricKey)
                        when (op) {
                            is WindowOp.RunningSum -> {
                                runningTotals[i] += v
                                map[op.alias] = runningTotals[i]
                            }
                            is WindowOp.MovingAverage -> {
                                val q = maQueues[i]!!
                                q.addLast(v)
                                maSums[i] += v
                                if (q.size > op.windowSize) {
                                    maSums[i] -= q.removeFirst()
                                }
                                map[op.alias] = maSums[i] / q.size
                            }
                            is WindowOp.Delta -> {
                                val prev = prevValues[i]
                                map[op.alias] = if (prev.isNaN()) 0.0 else (v - prev)
                                prevValues[i] = v
                            }
                        }
                    }
                }
            }

            output.add(
                TimeSeriesBucketRow(
                    bucketStartMs = row.key,
                    bucketEndMs = row.key + bucketMs,
                    count = row.count,
                    metrics = row.metrics,
                    distinctCounts = row.distinctCounts,
                    windowMetrics = windowMap
                )
            )
        }
        return output
    }
}

enum class JoinType { INNER, LEFT }

data class JoinedRow<L, R>(val left: L, val right: R?)

/**
 * Adaptive cross-collection join query supporting:
 * - Primary-Key Lookup Join (`onRightId`) with per-query memoization
 * - Secondary-Index Lookup Join (`onRightIndex`) with per-query memoization
 * - Single-Pass Hash Join (`on(leftKey, rightKey)`) in O(|L| + |R|)
 */
class KoreJoinQuery<L : Any, R : Any> internal constructor(
    private val leftSource: () -> Sequence<L>,
    private val right: KoreCollection<R>
) {
    private sealed class JoinStrategy<L, R> {
        class RightId<L, R>(val leftForeignKey: (L) -> String) : JoinStrategy<L, R>()
        class RightIndex<L, R>(val indexName: String, val leftKey: (L) -> String) : JoinStrategy<L, R>()
        class Hash<L, R>(val leftKey: (L) -> Any?, val rightKey: (R) -> Any?) : JoinStrategy<L, R>()
    }

    private var joinType: JoinType = JoinType.INNER
    private var strategy: JoinStrategy<L, R>? = null
    private val leftFilters = mutableListOf<(L) -> Boolean>()
    private val rightFilters = mutableListOf<(R) -> Boolean>()
    private val combinedFilters = mutableListOf<(L, R?) -> Boolean>()
    private var comparator: Comparator<JoinedRow<L, R>>? = null
    private var offsetCount: Int = 0
    private var limitCount: Int? = null

    fun innerJoin(): KoreJoinQuery<L, R> {
        joinType = JoinType.INNER
        return this
    }

    fun leftJoin(): KoreJoinQuery<L, R> {
        joinType = JoinType.LEFT
        return this
    }

    /**
     * O(1) primary-key lookup join against `right.getById(...)` with per-query memoization.
     */
    fun onRightId(leftForeignKey: (L) -> String): KoreJoinQuery<L, R> {
        strategy = JoinStrategy.RightId(leftForeignKey)
        return this
    }

    /**
     * Secondary-index lookup join against `right.getByIndex(indexName, ...)` with per-query memoization.
     */
    fun onRightIndex(indexName: String, leftKey: (L) -> String): KoreJoinQuery<L, R> {
        strategy = JoinStrategy.RightIndex(indexName, leftKey)
        return this
    }

    /**
     * O(|L| + |R|) hash join matching arbitrary keys from both sides.
     */
    fun on(leftKey: (L) -> Any?, rightKey: (R) -> Any?): KoreJoinQuery<L, R> {
        strategy = JoinStrategy.Hash(leftKey, rightKey)
        return this
    }

    fun whereLeft(predicate: (L) -> Boolean): KoreJoinQuery<L, R> {
        leftFilters.add(predicate)
        return this
    }

    fun whereRight(predicate: (R) -> Boolean): KoreJoinQuery<L, R> {
        rightFilters.add(predicate)
        return this
    }

    fun where(predicate: (L, R?) -> Boolean): KoreJoinQuery<L, R> {
        combinedFilters.add(predicate)
        return this
    }

    fun sortBy(comparator: Comparator<JoinedRow<L, R>>): KoreJoinQuery<L, R> {
        this.comparator = comparator
        return this
    }

    fun offset(n: Int): KoreJoinQuery<L, R> {
        offsetCount = n.coerceAtLeast(0)
        return this
    }

    fun limit(n: Int): KoreJoinQuery<L, R> {
        limitCount = n
        return this
    }

    private fun passesLeft(item: L): Boolean {
        for (f in leftFilters) if (!f(item)) return false
        return true
    }

    private fun passesRight(item: R): Boolean {
        for (f in rightFilters) if (!f(item)) return false
        return true
    }

    private fun passesCombined(left: L, right: R?): Boolean {
        for (f in combinedFilters) if (!f(left, right)) return false
        return true
    }

    fun asSequence(): Sequence<JoinedRow<L, R>> {
        val strat = checkNotNull(strategy) {
            "Join strategy not specified. Call onRightId(), onRightIndex(), or on() before executing."
        }
        return sequence {
            when (strat) {
                is JoinStrategy.RightId -> {
                    val memo = HashMap<String, R?>()
                    val hasMemo = HashSet<String>()
                    for (leftItem in leftSource()) {
                        if (!passesLeft(leftItem)) continue
                        val fk = strat.leftForeignKey(leftItem)
                        val rightItem: R? = if (hasMemo.add(fk)) {
                            val fetched = right.getById(fk)?.takeIf { passesRight(it) }
                            memo[fk] = fetched
                            fetched
                        } else {
                            memo[fk]
                        }
                        if (rightItem != null) {
                            if (passesCombined(leftItem, rightItem)) {
                                yield(JoinedRow(leftItem, rightItem))
                            }
                        } else if (joinType == JoinType.LEFT) {
                            if (passesCombined(leftItem, null)) {
                                yield(JoinedRow(leftItem, null))
                            }
                        }
                    }
                }
                is JoinStrategy.RightIndex -> {
                    val memo = HashMap<String, List<R>>()
                    for (leftItem in leftSource()) {
                        if (!passesLeft(leftItem)) continue
                        val k = strat.leftKey(leftItem)
                        val matches = memo.getOrPut(k) {
                            val raw = right.getByIndex(strat.indexName, k)
                            if (rightFilters.isEmpty()) raw else raw.filter { passesRight(it) }
                        }
                        if (matches.isNotEmpty()) {
                            for (r in matches) {
                                if (passesCombined(leftItem, r)) {
                                    yield(JoinedRow(leftItem, r))
                                }
                            }
                        } else if (joinType == JoinType.LEFT) {
                            if (passesCombined(leftItem, null)) {
                                yield(JoinedRow(leftItem, null))
                            }
                        }
                    }
                }
                is JoinStrategy.Hash -> {
                    val hashTable = HashMap<Any?, MutableList<R>>()
                    for (rightItem in right.asSequence()) {
                        if (!passesRight(rightItem)) continue
                        val rk = strat.rightKey(rightItem)
                        hashTable.getOrPut(rk) { ArrayList(2) }.add(rightItem)
                    }
                    for (leftItem in leftSource()) {
                        if (!passesLeft(leftItem)) continue
                        val lk = strat.leftKey(leftItem)
                        val matches = hashTable[lk]
                        if (matches != null && matches.isNotEmpty()) {
                            for (r in matches) {
                                if (passesCombined(leftItem, r)) {
                                    yield(JoinedRow(leftItem, r))
                                }
                            }
                        } else if (joinType == JoinType.LEFT) {
                            if (passesCombined(leftItem, null)) {
                                yield(JoinedRow(leftItem, null))
                            }
                        }
                    }
                }
            }
        }
    }

    fun execute(): List<JoinedRow<L, R>> {
        val seq = asSequence()
        val cmp = comparator
        if (cmp != null) {
            val lim = limitCount
            if (lim != null) {
                if (lim <= 0) return emptyList()
                val k = offsetCount + lim
                val heap = PriorityQueue<JoinedRow<L, R>>(k + 1, cmp.reversed())
                for (row in seq) {
                    if (heap.size < k) {
                        heap.offer(row)
                    } else if (cmp.compare(row, heap.peek()!!) < 0) {
                        heap.poll()
                        heap.offer(row)
                    }
                }
                val top = ArrayList<JoinedRow<L, R>>(heap.size)
                while (heap.isNotEmpty()) top.add(heap.poll()!!)
                top.sortWith(cmp)
                val from = offsetCount.coerceAtMost(top.size)
                val to = (from + lim).coerceAtMost(top.size)
                return if (from == 0 && to == top.size) top else top.subList(from, to).toList()
            }
            val list = seq.toMutableList()
            list.sortWith(cmp)
            val from = offsetCount.coerceAtMost(list.size)
            return if (from == 0) list else list.subList(from, list.size).toList()
        }

        var s = seq
        if (offsetCount > 0) s = s.drop(offsetCount)
        if (limitCount != null) s = s.take(limitCount!!.coerceAtLeast(0))
        return s.toList()
    }

    fun <Out> executeProjected(transform: (L, R?) -> Out): List<Out> =
        execute().map { transform(it.left, it.right) }

    fun count(): Long {
        var c = 0L
        for (@Suppress("UNUSED_VARIABLE") ignored in asSequence()) {
            c++
        }
        return c
    }

    fun <K> groupBy(keySelector: (L, R?) -> K): GroupedReportQuery<JoinedRow<L, R>, K> =
        GroupedReportQuery(source = { asSequence() }, keySelector = { keySelector(it.left, it.right) })

    fun aggregate(block: ReportAggregationBuilder<JoinedRow<L, R>>.() -> Unit): GroupReportRow<String> {
        val spec = ReportAggregationBuilder<JoinedRow<L, R>>().apply(block).build()
        val acc = GroupAccumulator(spec)
        for (row in asSequence()) {
            acc.accept(row)
        }
        return acc.finish("all")
    }
}
