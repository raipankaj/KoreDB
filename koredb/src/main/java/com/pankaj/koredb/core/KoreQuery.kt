package com.pankaj.koredb.core

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.distinctUntilChanged
import java.util.PriorityQueue

/**
 * A fluent query builder for KoreDB collections.
 *
 * Provides range queries, aggregation, sorting, and limiting — capabilities
 * that close the gap with Room/Realm without requiring SQL.
 *
 * Usage:
 * ```kotlin
 * // Range query
 * val results = collection.query()
 *     .where("price") { it.toDouble() > 10 && it.toDouble() < 100 }
 *     .sortBy("price") { it.toDouble() }
 *     .limit(20)
 *     .execute()
 *
 * // Aggregation
 * val stats = collection.query()
 *     .where("category") { it == "shoes" }
 *     .aggregate {
 *         count()
 *         sum("price") { it.toDouble() }
 *         avg("price") { it.toDouble() }
 *         min("price") { it.toDouble() }
 *         max("price") { it.toDouble() }
 *     }
 * ```
 *
 * @param T The document type.
 * @param collection The source collection.
 * @param propertyExtractors Map of property names to extraction functions.
 */
class KoreQuery<T>(
    private val collection: KoreCollection<T>,
    private val propertyExtractors: Map<String, (T) -> String>
) {
    private val filters = mutableListOf<(T) -> Boolean>()
    private val equalityFilters = mutableMapOf<String, String>()
    private val inFilters = mutableMapOf<String, Set<String>>()
    private val numericRangeFilters = mutableMapOf<String, Pair<Double, Double>>()
    private val comparators = mutableListOf<Comparator<T>>()
    private var distinctSelector: ((T) -> Any?)? = null
    private var limitCount: Int? = null
    private var offsetCount: Int = 0

    /**
     * Filters documents where the property equals the specified value.
     * If a secondary index exists on [propertyName], KoreDB will push down
     * the query directly to the index rather than performing a full collection scan.
     */
    fun whereEq(propertyName: String, value: String): KoreQuery<T> {
        equalityFilters[propertyName] = value
        val multiExtractor = collection.getMultiValueExtractor(propertyName)
        if (multiExtractor != null) {
            filters.add { doc -> multiExtractor(doc).any { it == value } }
        } else {
            val extractor = propertyExtractors[propertyName]
            if (extractor != null) {
                filters.add { doc -> extractor(doc) == value }
            }
        }
        return this
    }

    /**
     * Filters documents where the property value is contained in [values].
     * If a secondary index exists on [propertyName], KoreDB pushes down the multi-point
     * lookup directly to the index instead of scanning the entire collection.
     */
    fun whereIn(propertyName: String, values: Collection<String>): KoreQuery<T> {
        val valueSet = if (values is Set<String>) values else values.toHashSet()
        inFilters[propertyName] = valueSet
        val multiExtractor = collection.getMultiValueExtractor(propertyName)
        if (multiExtractor != null) {
            filters.add { doc -> multiExtractor(doc).any { it in valueSet } }
        } else {
            val extractor = propertyExtractors[propertyName]
            if (extractor != null) {
                filters.add { doc -> extractor(doc) in valueSet }
            }
        }
        return this
    }

    /**
     * Filters documents where the property does not equal [value].
     */
    fun whereNotEq(propertyName: String, value: String): KoreQuery<T> {
        val extractor = propertyExtractors[propertyName]
        if (extractor != null) {
            filters.add { doc -> extractor(doc) != value }
        }
        return this
    }

    /**
     * Filters documents where the property starts with [prefix].
     */
    fun whereStartsWith(propertyName: String, prefix: String, ignoreCase: Boolean = false): KoreQuery<T> {
        val extractor = propertyExtractors[propertyName]
        if (extractor != null) {
            filters.add { doc -> extractor(doc).startsWith(prefix, ignoreCase = ignoreCase) }
        }
        return this
    }

    /**
     * Filters documents where the property contains [substring].
     */
    fun whereContains(propertyName: String, substring: String, ignoreCase: Boolean = true): KoreQuery<T> {
        val extractor = propertyExtractors[propertyName]
        if (extractor != null) {
            filters.add { doc -> extractor(doc).contains(substring, ignoreCase = ignoreCase) }
        }
        return this
    }

    /**
     * Filters documents where a numeric property falls within the range [min, max] (inclusive).
     * If a numeric index exists on [propertyName], KoreDB pushes down the range query
     * directly into an O(log N) LSM-tree binary seek.
     */
    fun whereBetween(propertyName: String, min: Double, max: Double): KoreQuery<T> {
        numericRangeFilters[propertyName] = Pair(min, max)
        val numExtractor = collection.getNumericExtractor(propertyName)
        if (numExtractor != null) {
            filters.add { doc ->
                val v = numExtractor(doc)
                v in min..max
            }
        } else {
            val strExtractor = propertyExtractors[propertyName]
            if (strExtractor != null) {
                filters.add { doc ->
                    val v = strExtractor(doc).toDoubleOrNull()
                    v != null && v in min..max
                }
            }
        }
        return this
    }

    /** Filters documents where numeric property is strictly greater than [min]. */
    fun whereGt(propertyName: String, min: Double): KoreQuery<T> = whereBetween(propertyName, Math.nextUp(min), Double.MAX_VALUE)

    /** Filters documents where numeric property is greater than or equal to [min]. */
    fun whereGte(propertyName: String, min: Double): KoreQuery<T> = whereBetween(propertyName, min, Double.MAX_VALUE)

    /** Filters documents where numeric property is strictly less than [max]. */
    fun whereLt(propertyName: String, max: Double): KoreQuery<T> = whereBetween(propertyName, Double.NEGATIVE_INFINITY, Math.nextDown(max))

    /** Filters documents where numeric property is less than or equal to [max]. */
    fun whereLte(propertyName: String, max: Double): KoreQuery<T> = whereBetween(propertyName, Double.NEGATIVE_INFINITY, max)

    /**
     * Filters documents where the extracted property value matches the predicate.
     *
     * ```kotlin
     * .where("price") { it.toDoubleOrNull()?.let { p -> p > 10 } ?: false }
     * ```
     */
    fun where(propertyName: String, predicate: (String) -> Boolean): KoreQuery<T> {
        val extractor = propertyExtractors[propertyName]
        if (extractor != null) {
            filters.add { doc -> predicate(extractor(doc)) }
        }
        return this
    }

    /**
     * Filters documents using a raw predicate on the document object.
     */
    fun filter(predicate: (T) -> Boolean): KoreQuery<T> {
        filters.add(predicate)
        return this
    }

    /**
     * Sorts results by a property value, replacing any previously configured sort order.
     */
    @Suppress("UNCHECKED_CAST")
    fun <R : Comparable<R>> sortBy(
        propertyName: String,
        descending: Boolean = false,
        transform: (String) -> R
    ): KoreQuery<T> {
        val extractor = propertyExtractors[propertyName]
        if (extractor != null) {
            comparators.clear()
            comparators.add(buildPropertyComparator(extractor, descending, transform))
        }
        return this
    }

    /**
     * Appends a secondary tie-breaker sort key on a registered property.
     */
    fun <R : Comparable<R>> thenBy(
        propertyName: String,
        descending: Boolean = false,
        transform: (String) -> R
    ): KoreQuery<T> {
        val extractor = propertyExtractors[propertyName]
        if (extractor != null) {
            comparators.add(buildPropertyComparator(extractor, descending, transform))
        }
        return this
    }

    /**
     * Sorts results by an arbitrary selector directly on [T].
     */
    fun <R : Comparable<R>> sortByValue(
        descending: Boolean = false,
        selector: (T) -> R
    ): KoreQuery<T> {
        comparators.clear()
        comparators.add(if (descending) compareByDescending(selector) else compareBy(selector))
        return this
    }

    /**
     * Appends a secondary tie-breaker sort selector directly on [T].
     */
    fun <R : Comparable<R>> thenByValue(
        descending: Boolean = false,
        selector: (T) -> R
    ): KoreQuery<T> {
        comparators.add(if (descending) compareByDescending(selector) else compareBy(selector))
        return this
    }

    /**
     * Deduplicates matching documents by the key returned from [selector].
     */
    fun distinctBy(selector: (T) -> Any?): KoreQuery<T> {
        distinctSelector = selector
        return this
    }

    private fun <R : Comparable<R>> buildPropertyComparator(
        extractor: (T) -> String,
        descending: Boolean,
        transform: (String) -> R
    ): Comparator<T> = Comparator { a, b ->
        val cmp = transform(extractor(a)).compareTo(transform(extractor(b)))
        if (descending) -cmp else cmp
    }

    private fun combinedComparator(): Comparator<T>? {
        if (comparators.isEmpty()) return null
        if (comparators.size == 1) return comparators[0]
        val snapshot = comparators.toList()
        return Comparator { a, b ->
            for (c in snapshot) {
                val r = c.compare(a, b)
                if (r != 0) return@Comparator r
            }
            0
        }
    }

    /** Limits the result count. */
    fun limit(n: Int): KoreQuery<T> { limitCount = n; return this }

    /** Skips the first [n] results. */
    fun offset(n: Int): KoreQuery<T> { offsetCount = n; return this }

    private fun resolveIndexedCandidates(effectiveLimitForIndex: Int? = null): List<T>? {
        // 1. Composite Index Pushdown (highest selectivity when 2+ equality filters match a composite index)
        if (equalityFilters.size >= 2) {
            var bestCompName: String? = null
            var bestCompFields: List<String>? = null
            for ((compName, fields) in collection.getCompositeIndexes()) {
                if (fields.all { equalityFilters.containsKey(it) }) {
                    if (bestCompFields == null || fields.size > bestCompFields.size) {
                        bestCompName = compName
                        bestCompFields = fields
                    }
                }
            }
            if (bestCompName != null && bestCompFields != null) {
                val values = bestCompFields.map { equalityFilters[it]!! }
                return collection.getByCompositeIndex(bestCompName, values, effectiveLimitForIndex)
            }
        }

        // 2. Multi-Index Intersection (key-only ID sets intersected smallest-first before deserializing docs)
        val indexedEqs = equalityFilters.entries.filter { collection.hasIndex(it.key) }
        val indexedIns = inFilters.entries.filter { collection.hasIndex(it.key) }
        val indexedRanges = numericRangeFilters.entries.filter { collection.hasNumericIndex(it.key) }
        val totalIndexedPredicates = indexedEqs.size + indexedIns.size + indexedRanges.size

        if (totalIndexedPredicates >= 2) {
            val candidateIdSets = ArrayList<MutableSet<String>>(totalIndexedPredicates)

            for ((propName, propVal) in indexedEqs) {
                val ids = collection.getIdsByIndex(propName, propVal)
                if (ids.isEmpty()) return emptyList()
                candidateIdSets.add(ids)
            }

            for ((propName, values) in indexedIns) {
                if (values.isEmpty()) return emptyList()
                val union = LinkedHashSet<String>()
                for (v in values) {
                    union.addAll(collection.getIdsByIndex(propName, v))
                }
                if (union.isEmpty()) return emptyList()
                candidateIdSets.add(union)
            }

            for ((propName, range) in indexedRanges) {
                val ids = collection.getIdsByNumericRange(propName, range.first, range.second)
                if (ids.isEmpty()) return emptyList()
                candidateIdSets.add(ids)
            }

            candidateIdSets.sortBy { it.size }
            val intersection = LinkedHashSet(candidateIdSets[0])
            for (i in 1 until candidateIdSets.size) {
                intersection.retainAll(candidateIdSets[i])
                if (intersection.isEmpty()) return emptyList()
            }

            val hydrated = ArrayList<T>(intersection.size)
            for (id in intersection) {
                val doc = collection.getById(id) ?: continue
                hydrated.add(doc)
            }
            return hydrated
        }

        // 3. Single-Field or Multi-Value Equality Index Pushdown
        for ((propName, propVal) in indexedEqs) {
            return collection.getByIndex(propName, propVal, effectiveLimitForIndex)
        }

        // 4. Multi-Point IN Index Pushdown
        for ((propName, values) in indexedIns) {
            if (values.isEmpty()) return emptyList()
            val isMultiValue = collection.hasMultiValueIndex(propName)
            if (isMultiValue) {
                val deduplicated = LinkedHashSet<T>()
                for (v in values) {
                    val remaining = if (effectiveLimitForIndex != null) {
                        (effectiveLimitForIndex - deduplicated.size).coerceAtLeast(0)
                    } else null
                    if (remaining != null && remaining == 0) break
                    deduplicated.addAll(collection.getByIndex(propName, v, null))
                    if (effectiveLimitForIndex != null && deduplicated.size >= effectiveLimitForIndex) break
                }
                return deduplicated.toList()
            } else {
                val combined = ArrayList<T>()
                for (v in values) {
                    val remaining = if (effectiveLimitForIndex != null) {
                        (effectiveLimitForIndex - combined.size).coerceAtLeast(0)
                    } else null
                    if (remaining != null && remaining == 0) break
                    combined.addAll(collection.getByIndex(propName, v, remaining))
                }
                return combined
            }
        }

        // 5. Numeric Range Index Pushdown
        for ((propName, range) in indexedRanges) {
            return collection.getByNumericRange(propName, range.first, range.second, effectiveLimitForIndex)
        }
        return null
    }

    /**
     * Returns a lazy sequence of matching documents after index pushdown, filters, and `distinctBy`.
     */
    internal fun matchingSequence(effectiveLimitForIndex: Int? = null): Sequence<T> {
        val indexedCandidates = resolveIndexedCandidates(effectiveLimitForIndex)
        var seq: Sequence<T> = indexedCandidates?.asSequence() ?: collection.asSequence()
        for (filter in filters) {
            seq = seq.filter(filter)
        }
        val dist = distinctSelector
        if (dist != null) {
            seq = seq.distinctBy(dist)
        }
        return seq
    }

    /**
     * Executes the query and returns matching documents with early-termination streaming.
     * Leverages index pushdown, multi-index intersection, and bounded Top-K heap sorting when limited.
     */
    fun execute(): List<T> {
        val cmp = combinedComparator()
        val canPushDownLimit = cmp == null && limitCount != null && distinctSelector == null
        val effectiveLimitForIndex = if (canPushDownLimit && filters.size <= 1) {
            offsetCount + limitCount!!
        } else null

        var seq = matchingSequence(effectiveLimitForIndex)

        if (cmp != null) {
            val lim = limitCount
            if (lim != null) {
                if (lim <= 0) return emptyList()
                val k = offsetCount + lim
                // Bounded Top-K heap: O(N log K) time and O(K) RAM instead of full O(N log N) sort
                val heap = PriorityQueue<T>(k + 1, cmp.reversed())
                for (doc in seq) {
                    if (heap.size < k) {
                        heap.offer(doc)
                    } else if (cmp.compare(doc, heap.peek()!!) < 0) {
                        heap.poll()
                        heap.offer(doc)
                    }
                }
                val top = ArrayList<T>(heap.size)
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

        // Apply offset + limit lazily without collecting entire dataset
        if (offsetCount > 0) seq = seq.drop(offsetCount)
        if (limitCount != null) seq = seq.take(limitCount!!.coerceAtLeast(0))

        return seq.toList()
    }

    /**
     * Returns the first matching document, or `null` if no document matches.
     * Uses early termination when no sorting is specified.
     */
    fun firstOrNull(): T? {
        val prevLimit = limitCount
        return try {
            limitCount = 1
            execute().firstOrNull()
        } finally {
            limitCount = prevLimit
        }
    }

    /**
     * Returns `true` if at least one document matches the query predicates.
     * Bypasses sorting and terminates on the first matching record.
     */
    fun exists(): Boolean {
        val prevLimit = limitCount
        val prevOffset = offsetCount
        val prevComparators = comparators.toList()
        return try {
            limitCount = 1
            offsetCount = 0
            comparators.clear()
            execute().isNotEmpty()
        } finally {
            limitCount = prevLimit
            offsetCount = prevOffset
            comparators.clear()
            comparators.addAll(prevComparators)
        }
    }

    /**
     * Converts this query into a cold [kotlinx.coroutines.flow.Flow] that emits the matching result list immediately,
     * and subsequently re-evaluates and emits whenever relevant collection mutations occur.
     */
    fun asFlow(): Flow<List<T>> = flow {
        emit(execute())
        collection.internalUpdates.collect {
            emit(execute())
        }
    }.distinctUntilChanged()

    /**
     * Executes the query and computes single-pass streaming aggregation results.
     */
    fun aggregate(block: AggregationBuilder<T>.() -> Unit): AggregationResult {
        val builder = AggregationBuilder<T>(propertyExtractors)
        builder.block()
        return builder.computeStreaming(matchingSequence())
    }

    /**
     * Groups matching documents by an arbitrary key selector for streaming reporting queries.
     */
    fun <K> groupByKey(keySelector: (T) -> K): GroupedReportQuery<T, K> =
        GroupedReportQuery(source = { matchingSequence() }, keySelector = keySelector)

    /**
     * Groups matching documents by one or more registered property names.
     */
    fun groupBy(vararg propertyNames: String): GroupedReportQuery<T, List<String>> {
        val extractors = propertyNames.map { prop ->
            propertyExtractors[prop] ?: error("Property '$prop' is not registered on collection '${collection.name}'.")
        }
        return GroupedReportQuery(
            source = { matchingSequence() },
            keySelector = { doc -> extractors.map { it(doc) } }
        )
    }

    /**
     * Computes Top-[n] documents per group using bounded per-group heaps (O(N log n)).
     */
    fun <K> topNPerGroup(
        n: Int,
        groupBy: (T) -> K,
        comparator: Comparator<T>
    ): Map<K, List<T>> {
        if (n <= 0) return emptyMap()
        val heaps = LinkedHashMap<K, PriorityQueue<T>>()
        val reversed = comparator.reversed()
        for (doc in matchingSequence()) {
            val k = groupBy(doc)
            val heap = heaps.getOrPut(k) { PriorityQueue(n + 1, reversed) }
            if (heap.size < n) {
                heap.offer(doc)
            } else if (comparator.compare(doc, heap.peek()!!) < 0) {
                heap.poll()
                heap.offer(doc)
            }
        }
        val result = LinkedHashMap<K, List<T>>(heaps.size)
        for ((k, heap) in heaps) {
            val items = ArrayList<T>(heap.size)
            while (heap.isNotEmpty()) items.add(heap.poll()!!)
            items.sortWith(comparator)
            result[k] = items
        }
        return result
    }

    /**
     * Computes Top-[n] documents per group ordered by [orderBy].
     */
    fun <K, R : Comparable<R>> topNPerGroupBy(
        n: Int,
        descending: Boolean = true,
        groupBy: (T) -> K,
        orderBy: (T) -> R
    ): Map<K, List<T>> {
        val cmp: Comparator<T> = if (descending) compareByDescending(orderBy) else compareBy(orderBy)
        return topNPerGroup(n, groupBy, cmp)
    }

    /**
     * Buckets matching documents chronologically into fixed [bucketMs] intervals for time-series reporting.
     */
    fun bucketByTime(
        bucketMs: Long,
        timestampExtractor: (T) -> Long
    ): TimeSeriesReportQuery<T> = TimeSeriesReportQuery(
        source = { matchingSequence() },
        bucketMs = bucketMs,
        timestampExtractor = timestampExtractor
    )

    /** Returns the count of matching documents. */
    fun count(): Int {
        if (filters.isEmpty() && equalityFilters.isEmpty() && inFilters.isEmpty() &&
            numericRangeFilters.isEmpty() && distinctSelector == null
        ) {
            return collection.count()
        }
        val indexedCandidates = resolveIndexedCandidates()
        if (indexedCandidates != null && filters.size <= 1 && distinctSelector == null) {
            return indexedCandidates.size
        }
        return matchingSequence().count()
    }
}

/**
 * Builder for single-pass streaming aggregation operations
 * (`count`, `countDistinct`, `sum`, `avg`, `min`, `max`, `stdDev`, `median`, `percentile`).
 */
class AggregationBuilder<T>(
    private val extractors: Map<String, (T) -> String>
) {
    internal data class AggOp(
        val name: String,
        val field: String,
        val percentile: Double = 0.0,
        val transform: (String) -> Double
    )

    internal val ops = mutableListOf<AggOp>()
    internal val distinctFields = mutableListOf<String>()
    internal var doCount = false

    fun count() { doCount = true }

    fun countDistinct(field: String) {
        distinctFields.add(field)
    }

    fun sum(field: String, transform: (String) -> Double = { it.toDouble() }) {
        ops.add(AggOp("sum", field, transform = transform))
    }

    fun avg(field: String, transform: (String) -> Double = { it.toDouble() }) {
        ops.add(AggOp("avg", field, transform = transform))
    }

    fun min(field: String, transform: (String) -> Double = { it.toDouble() }) {
        ops.add(AggOp("min", field, transform = transform))
    }

    fun max(field: String, transform: (String) -> Double = { it.toDouble() }) {
        ops.add(AggOp("max", field, transform = transform))
    }

    fun stdDev(field: String, transform: (String) -> Double = { it.toDouble() }) {
        ops.add(AggOp("stdDev", field, transform = transform))
    }

    fun median(field: String, transform: (String) -> Double = { it.toDouble() }) {
        ops.add(AggOp("median", field, percentile = 50.0, transform = transform))
    }

    fun percentile(field: String, percentile: Double, transform: (String) -> Double = { it.toDouble() }) {
        require(percentile in 0.0..100.0) { "Percentile must be in 0.0..100.0, got $percentile" }
        ops.add(AggOp("percentile", field, percentile = percentile, transform = transform))
    }

    fun compute(data: List<T>): AggregationResult = computeStreaming(data.asSequence())

    fun computeStreaming(data: Sequence<T>): AggregationResult {
        val opExtractors = ops.map { extractors[it.field] }
        val opAccumulators = Array(ops.size) { i ->
            val name = ops[i].name
            NumericStatsAccumulator(trackSamples = (name == "median" || name == "percentile"))
        }
        val distinctExtractors = distinctFields.map { extractors[it] }
        val distinctSets = Array(distinctFields.size) { HashSet<String>() }

        var totalCount = 0
        for (doc in data) {
            totalCount++
            for (i in ops.indices) {
                val extractor = opExtractors[i] ?: continue
                val value = try {
                    ops[i].transform(extractor(doc))
                } catch (_: Exception) {
                    continue
                }
                opAccumulators[i].add(value)
            }
            for (i in distinctFields.indices) {
                val extractor = distinctExtractors[i] ?: continue
                distinctSets[i].add(extractor(doc))
            }
        }

        val results = mutableMapOf<String, Any>()
        if (doCount) results["count"] = totalCount

        for (i in ops.indices) {
            val op = ops[i]
            val acc = opAccumulators[i]
            if (acc.count == 0L) continue
            val key = when (op.name) {
                "percentile" -> formatPercentileKey(op.field, op.percentile)
                else -> "${op.name}(${op.field})"
            }
            results[key] = when (op.name) {
                "sum" -> acc.sum
                "avg" -> acc.avg
                "min" -> acc.min
                "max" -> acc.max
                "stdDev" -> acc.stdDev
                "median" -> acc.percentile(50.0)
                "percentile" -> acc.percentile(op.percentile)
                else -> 0.0
            }
        }

        for (i in distinctFields.indices) {
            if (distinctExtractors[i] == null) continue
            results["countDistinct(${distinctFields[i]})"] = distinctSets[i].size
        }

        return AggregationResult(results)
    }
}

/**
 * Holds the results of an aggregation query.
 */
data class AggregationResult(private val values: Map<String, Any>) {
    fun getCount(): Int = values["count"] as? Int ?: 0
    fun getCountDistinct(field: String): Int = values["countDistinct($field)"] as? Int ?: 0
    fun getDouble(key: String): Double? = values[key] as? Double
    fun getSum(field: String): Double? = values["sum($field)"] as? Double
    fun getAvg(field: String): Double? = values["avg($field)"] as? Double
    fun getMin(field: String): Double? = values["min($field)"] as? Double
    fun getMax(field: String): Double? = values["max($field)"] as? Double
    fun getStdDev(field: String): Double? = values["stdDev($field)"] as? Double
    fun getMedian(field: String): Double? = values["median($field)"] as? Double
    fun getPercentile(field: String, percentile: Double): Double? =
        values[formatPercentileKey(field, percentile)] as? Double
    fun toMap(): Map<String, Any> = values
    override fun toString(): String = values.entries.joinToString(", ") { "${it.key}=${it.value}" }
}
