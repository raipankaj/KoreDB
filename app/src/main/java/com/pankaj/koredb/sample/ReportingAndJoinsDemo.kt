package com.pankaj.koredb.sample

import com.pankaj.koredb.core.TimeBucket
import com.pankaj.koredb.db.KoreDatabase

/**
 * Showcases single-pass streaming aggregations, GROUP BY / HAVING, percentiles,
 * topNPerGroupBy, time-series window functions, and cross-collection joins.
 */
object ReportingAndJoinsDemo {

    suspend fun run(db: KoreDatabase): DemoExecutionResult {
        val start = System.currentTimeMillis()
        val customers = db.binaryCollection<Customer>("showcase_customers")
        val orders = db.binaryCollection<Order>("showcase_orders")
        orders.registerProperty("category") { it.category }
        orders.registerProperty("amount") { it.amount.toString() }

        customers.insertBatch(
            mapOf(
                "c1" to Customer("c1", "Aarav", "APAC", "gold"),
                "c2" to Customer("c2", "Maya", "US", "gold"),
                "c3" to Customer("c3", "Liam", "US", "silver"),
                "c4" to Customer("c4", "Sofia", "EU", "platinum")
            )
        )

        val day = TimeBucket.DAY
        orders.insertBatch(
            mapOf(
                "o1" to Order("o1", "c1", "audio", 349.0, 0 * day + 1_000),
                "o2" to Order("o2", "c1", "peripherals", 129.0, 0 * day + 5_000),
                "o3" to Order("o3", "c2", "audio", 169.0, 1 * day + 1_000),
                "o4" to Order("o4", "c2", "displays", 449.0, 1 * day + 5_000),
                "o5" to Order("o5", "c3", "peripherals", 99.0, 2 * day + 1_000),
                "o6" to Order("o6", "c4", "displays", 449.0, 2 * day + 5_000),
                "o7" to Order("o7", "c4", "audio", 329.0, 3 * day + 1_000),
                "o8" to Order("o8", "c4", "audio", 199.0, 3 * day + 5_000)
            )
        )

        // 1. Single-pass overall stats (no intermediate List<Double>)
        val overall = orders.query().aggregate {
            count()
            countDistinct("customer")
            sum("amount")
            avg("amount")
            median("amount")
            percentile("amount", 95.0)
            stdDev("amount")
        }

        // 2. GroupBy category + HAVING + sortByMetric
        val byCategory = orders.query()
            .groupBy("category")
            .aggregate {
                sum("amount") { it.amount }
                avg("amount") { it.amount }
                countDistinct("buyers") { it.customerId }
            }
            .having { it.count >= 2L }
            .sortByMetric("sum(amount)", descending = true)
            .execute()

        // 3. Cross-collection Primary-Key Lookup Join piped into groupBy
        val revenueByRegion = db.join(orders, customers)
            .innerJoin()
            .onRightId { it.customerId }
            .groupBy { _, c -> c!!.region }
            .aggregate { sum("amount") { it.left.amount } }
            .sortByMetric("sum(amount)", descending = true)
            .execute()

        // 4. Time-series daily buckets with running sum, MA-2, and delta
        val series = orders.query()
            .bucketByTime(TimeBucket.DAY) { it.timestampMs }
            .aggregate { sum("amount") { it.amount } }
            .runningSum("sum(amount)")
            .movingAverage("sum(amount)", windowSize = 2)
            .delta("sum(amount)")
            .execute()

        // 5. Top-1 order per category via bounded per-group heaps
        val topPerCategory = orders.query().topNPerGroupBy(
            n = 1,
            descending = true,
            groupBy = { it.category },
            orderBy = { it.amount }
        )

        val elapsed = System.currentTimeMillis() - start
        val lines = buildList {
            add("Overall: ${orders.count()} orders | sum=$${"%.0f".format(overall.getSum("amount") ?: 0.0)} | med=$${"%.0f".format(overall.getMedian("amount") ?: 0.0)} | p95=$${"%.0f".format(overall.getPercentile("amount", 95.0) ?: 0.0)} | σ=${"%.1f".format(overall.getStdDev("amount") ?: 0.0)}")
            add("GROUP BY category (HAVING count >= 2):")
            byCategory.forEach { add("  • ${it.key.first()}: $${"%.0f".format(it.getSum("amount") ?: 0.0)} (${it.count} orders, ${it.getCountDistinct("buyers")} buyers)") }
            add("JOIN orders ⋈ customers -> revenue by region:")
            revenueByRegion.forEach { add("  • ${it.key}: $${"%.0f".format(it.getSum("amount") ?: 0.0)} (${it.count} orders)") }
            add("Daily time-series (running sum | MA2 | Δ):")
            series.forEachIndexed { idx, b ->
                add("  • Day $idx: $${"%.0f".format(b.getSum("amount") ?: 0.0)} | run=$${"%.0f".format(b.getWindowMetric("running_sum(amount)") ?: 0.0)} | ma2=$${"%.0f".format(b.getWindowMetric("ma2_sum(amount)") ?: 0.0)} | Δ=${"%.0f".format(b.getWindowMetric("delta_sum(amount)") ?: 0.0)}")
            }
            add("Top-1 per category: " + topPerCategory.entries.joinToString { "${it.key}=${it.value.first().id}($${it.value.first().amount.toInt()})" })
        }
        return DemoExecutionResult(
            title = "Reporting & Cross-Collection Joins",
            durationMs = elapsed,
            summary = "Computed streaming percentiles, GROUP BY/HAVING, PK join & time-series windows.",
            lines = lines
        )
    }
}
