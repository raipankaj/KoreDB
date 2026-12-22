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

import com.pankaj.koredb.db.KoreDatabase
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.Serializable
import org.junit.After
import org.junit.Assert.*
import org.junit.Before
import org.junit.Test
import java.io.File
import java.util.UUID

class ReportingQueriesTest {

    private lateinit var testDir: File
    private lateinit var db: KoreDatabase

    @Serializable
    data class Customer(val id: String, val name: String, val region: String, val tier: String)

    @Serializable
    data class Order(
        val id: String,
        val customerId: String,
        val category: String,
        val region: String,
        val amount: Double,
        val timestampMs: Long
    )

    @Before
    fun setUp() {
        testDir = File("build/tmp/test_reporting_${UUID.randomUUID()}").apply { mkdirs() }
        db = KoreDatabase(testDir)
    }

    @After
    fun tearDown() {
        db.close()
        testDir.deleteRecursively()
    }

    private suspend fun seedOrders(): KoreCollection<Order> {
        val orders = db.collection<Order>("orders")
        orders.registerProperty("category") { it.category }
        orders.registerProperty("region") { it.region }
        orders.registerProperty("customerId") { it.customerId }
        orders.registerProperty("amount") { it.amount.toString() }
        val day = TimeBucket.DAY

        orders.insertBatch(
            mapOf(
                "o1" to Order("o1", "c1", "books", "US", 10.0, 0L * day + 1000L),
                "o2" to Order("o2", "c1", "books", "US", 20.0, 0L * day + 2000L),
                "o3" to Order("o3", "c2", "books", "US", 30.0, 1L * day + 1000L),
                "o4" to Order("o4", "c2", "tech", "US", 100.0, 1L * day + 2000L),
                "o5" to Order("o5", "c3", "tech", "EU", 200.0, 2L * day + 1000L),
                "o6" to Order("o6", "c3", "tech", "EU", 300.0, 2L * day + 2000L),
                "o7" to Order("o7", "c4", "tech", "EU", 400.0, 3L * day + 1000L)
            )
        )
        return orders
    }

    @Test
    fun testStreamingAggregateWithDistinctStdDevMedianPercentile() = runBlocking {
        val orders = seedOrders()
        val stats = orders.query().aggregate {
            count()
            countDistinct("customerId")
            sum("amount")
            avg("amount")
            min("amount")
            max("amount")
            stdDev("amount")
            median("amount")
            percentile("amount", 95.0)
        }

        assertEquals(7, stats.getCount())
        assertEquals(4, stats.getCountDistinct("customerId"))
        assertEquals(1060.0, stats.getSum("amount")!!, 0.001)
        assertEquals(1060.0 / 7.0, stats.getAvg("amount")!!, 0.001)
        assertEquals(10.0, stats.getMin("amount")!!, 0.001)
        assertEquals(400.0, stats.getMax("amount")!!, 0.001)
        assertEquals(100.0, stats.getMedian("amount")!!, 0.001)
        assertTrue(stats.getStdDev("amount")!! > 100.0)
        assertEquals(370.0, stats.getPercentile("amount", 95.0)!!, 0.001)
    }

    @Test
    fun testGroupByWithHavingSortLimitOffset() = runBlocking {
        val orders = seedOrders()

        val rows = orders.query()
            .groupBy("category", "region")
            .aggregate {
                sum("amount") { it.amount }
                avg("amount") { it.amount }
                countDistinct("customer") { it.customerId }
                median("amount") { it.amount }
            }
            .having { it.count >= 2L }
            .sortByMetric("sum(amount)", descending = true)
            .execute()

        assertEquals(2, rows.size)
        assertEquals(listOf("tech", "EU"), rows[0].key)
        assertEquals(900.0, rows[0].getSum("amount")!!, 0.001)
        assertEquals(300.0, rows[0].getAvg("amount")!!, 0.001)
        assertEquals(2, rows[0].getCountDistinct("customer"))
        assertEquals(300.0, rows[0].getMedian("amount")!!, 0.001)

        assertEquals(listOf("books", "US"), rows[1].key)
        assertEquals(60.0, rows[1].getSum("amount")!!, 0.001)

        val paged = orders.query()
            .groupByKey { it.category }
            .aggregate { sum("amount") { it.amount } }
            .sortByMetric("sum(amount)", descending = true)
            .offset(1)
            .limit(1)
            .execute()
        assertEquals(1, paged.size)
        assertEquals("books", paged[0].key)
    }

    @Test
    fun testMultiKeySortBoundedTopKAndDistinctBy() = runBlocking {
        val orders = seedOrders()

        val multiSorted = orders.query()
            .sortBy("region") { it }
            .thenBy("amount", descending = true) { it.toDouble() }
            .execute()

        assertEquals(listOf("o7", "o6", "o5", "o4", "o3", "o2", "o1"), multiSorted.map { it.id })

        // Verify bounded Top-K heap matches reference full sort + offset/limit
        val full = orders.query().sortByValue(descending = true) { it.amount }.execute()
        val topK = orders.query().sortByValue(descending = true) { it.amount }.offset(1).limit(3).execute()
        assertEquals(full.subList(1, 4).map { it.id }, topK.map { it.id })

        // Distinct by customerId
        val distinctCustomers = orders.query().distinctBy { it.customerId }.execute()
        assertEquals(4, distinctCustomers.size)
    }

    @Test
    fun testTopNPerGroupBy() = runBlocking {
        val orders = seedOrders()
        val top2 = orders.query().topNPerGroupBy(
            n = 2,
            descending = true,
            groupBy = { it.category },
            orderBy = { it.amount }
        )

        assertEquals(listOf("o3", "o2"), top2["books"]!!.map { it.id })
        assertEquals(listOf("o7", "o6"), top2["tech"]!!.map { it.id })
    }

    @Test
    fun testTimeSeriesBucketingWithWindowFunctions() = runBlocking {
        val orders = seedOrders()
        val buckets = orders.query()
            .bucketByTime(TimeBucket.DAY) { it.timestampMs }
            .aggregate { sum("amount") { it.amount } }
            .runningSum("sum(amount)")
            .movingAverage("sum(amount)", windowSize = 2)
            .delta("sum(amount)")
            .execute()

        assertEquals(4, buckets.size)
        // Daily sums: 30, 130, 500, 400
        assertEquals(30.0, buckets[0].getSum("amount")!!, 0.001)
        assertEquals(130.0, buckets[1].getSum("amount")!!, 0.001)
        assertEquals(500.0, buckets[2].getSum("amount")!!, 0.001)
        assertEquals(400.0, buckets[3].getSum("amount")!!, 0.001)

        // Running sums: 30, 160, 660, 1060
        assertEquals(30.0, buckets[0].getWindowMetric("running_sum(amount)")!!, 0.001)
        assertEquals(160.0, buckets[1].getWindowMetric("running_sum(amount)")!!, 0.001)
        assertEquals(660.0, buckets[2].getWindowMetric("running_sum(amount)")!!, 0.001)
        assertEquals(1060.0, buckets[3].getWindowMetric("running_sum(amount)")!!, 0.001)

        // Moving average (window=2): 30, 80, 315, 450
        assertEquals(30.0, buckets[0].getWindowMetric("ma2_sum(amount)")!!, 0.001)
        assertEquals(80.0, buckets[1].getWindowMetric("ma2_sum(amount)")!!, 0.001)
        assertEquals(315.0, buckets[2].getWindowMetric("ma2_sum(amount)")!!, 0.001)
        assertEquals(450.0, buckets[3].getWindowMetric("ma2_sum(amount)")!!, 0.001)

        // Delta: 0, +100, +370, -100
        assertEquals(0.0, buckets[0].getWindowMetric("delta_sum(amount)")!!, 0.001)
        assertEquals(100.0, buckets[1].getWindowMetric("delta_sum(amount)")!!, 0.001)
        assertEquals(370.0, buckets[2].getWindowMetric("delta_sum(amount)")!!, 0.001)
        assertEquals(-100.0, buckets[3].getWindowMetric("delta_sum(amount)")!!, 0.001)
    }

    @Test
    fun testCrossCollectionJoinsAndGroupedRevenue() = runBlocking {
        val customers = db.collection<Customer>("customers")
        customers.createIndex("region") { it.region }
        customers.insertBatch(
            mapOf(
                "c1" to Customer("c1", "Alice", "US", "gold"),
                "c2" to Customer("c2", "Bob", "US", "silver"),
                "c3" to Customer("c3", "Carlos", "EU", "gold")
            )
        )
        val orders = seedOrders() // Note: o7 references missing c4

        // 1. Primary-key INNER join excludes missing c4
        val inner = db.join(orders, customers)
            .innerJoin()
            .onRightId { it.customerId }
            .execute()
        assertEquals(6, inner.size)

        // 2. Primary-key LEFT join retains o7 with right == null
        val left = db.join(orders, customers)
            .leftJoin()
            .onRightId { it.customerId }
            .execute()
        assertEquals(7, left.size)
        assertNull(left.first { it.left.id == "o7" }.right)

        // 3. Secondary-index join (order.region -> customers.region)
        val byRegion = db.join(orders, customers)
            .onRightIndex("region") { it.region }
            .whereLeft { it.id == "o1" }
            .execute()
        assertEquals(setOf("c1", "c2"), byRegion.map { it.right!!.id }.toSet())

        // 4. Hash join piped directly into groupBy + aggregate
        val revenueByTier = db.join(orders, customers)
            .innerJoin()
            .on(leftKey = { it.customerId }, rightKey = { it.id })
            .groupBy { _, customer -> customer!!.tier }
            .aggregate { sum("amount") { it.left.amount } }
            .sortByMetric("sum(amount)", descending = true)
            .execute()

        assertEquals(2, revenueByTier.size)
        assertEquals("gold", revenueByTier[0].key)
        assertEquals(530.0, revenueByTier[0].getSum("amount")!!, 0.001) // c1 (30) + c3 (500)
        assertEquals("silver", revenueByTier[1].key)
        assertEquals(130.0, revenueByTier[1].getSum("amount")!!, 0.001) // c2 (130)
    }

    @Test
    fun testJoinAndGroupByPerformance20kOrders() = runBlocking {
        val customers = db.binaryCollection<Customer>("perf_customers")
        val custMap = HashMap<String, Customer>(1000)
        for (i in 0 until 1000) {
            val id = "c$i"
            custMap[id] = Customer(id, "User $i", "R${i % 10}", if (i % 5 == 0) "gold" else "std")
        }
        customers.insertBatch(custMap)

        val orders = db.binaryCollection<Order>("perf_orders")
        val orderMap = HashMap<String, Order>(20_000)
        for (i in 0 until 20_000) {
            val id = "o$i"
            orderMap[id] = Order(id, "c${i % 1000}", "cat${i % 8}", "R${i % 10}", (i % 500) + 1.0, i.toLong())
        }
        orders.insertBatch(orderMap)

        val startMs = System.currentTimeMillis()
        val report = db.join(orders, customers)
            .innerJoin()
            .onRightId { it.customerId }
            .groupBy { _, c -> c!!.region }
            .aggregate {
                sum("amount") { it.left.amount }
                avg("amount") { it.left.amount }
            }
            .sortByMetric("sum(amount)", descending = true)
            .execute()
        val elapsedMs = System.currentTimeMillis() - startMs

        assertEquals(10, report.size)
        assertEquals(20_000L, report.sumOf { it.count })
        assertTrue("Expected 20K join+groupBy to complete under 3000ms, took ${elapsedMs}ms", elapsedMs < 3000L)
    }
}
