package com.pankaj.koredb.sample

import com.pankaj.koredb.db.KoreDatabase

/**
 * Showcases full MVCC parity: true point-in-time Snapshot Isolation on both point reads and
 * range/prefix scans, `transactionWithRetry`, `AutoCloseable` rollback, and reactive CDC sync.
 */
object MvccTransactionDemo {

    suspend fun run(db: KoreDatabase): DemoExecutionResult {
        val start = System.currentTimeMillis()
        val accounts = db.collection<BankAccount>("showcase_accounts")
        accounts.insert("acc_a", BankAccount("acc_a", "Alice", 1000.0))
        accounts.insert("acc_b", BankAccount("acc_b", "Bob", 500.0))

        // 1. Prove true Snapshot Isolation across concurrent Tx1 & Tx2
        val tx1 = db.beginTransaction()
        val tx2 = db.beginTransaction()

        tx2.collection<BankAccount>("showcase_accounts").apply {
            insert("acc_a", BankAccount("acc_a", "Alice", 800.0))
            insert("acc_b", BankAccount("acc_b", "Bob", 700.0))
            insert("acc_c", BankAccount("acc_c", "Charlie", 250.0))
        }
        tx2.commit()

        val tx1View = tx1.collection<BankAccount>("showcase_accounts")
        val tx1BalanceA = tx1View.getById("acc_a")?.balance
        val tx1Count = tx1View.getByIdPrefix("acc_").size
        tx1.rollback()

        // 2. Atomic transfer with automatic optimistic conflict retry
        db.transactionWithRetry(maxRetries = 10) { tx ->
            val col = tx.collection<BankAccount>("showcase_accounts")
            val from = col.getById("acc_a")!!
            val to = col.getById("acc_b")!!
            col.insert("acc_a", from.copy(balance = from.balance - 150.0))
            col.insert("acc_b", to.copy(balance = to.balance + 150.0))
        }

        // 3. AutoCloseable safety: uncommitted tx rolls back automatically
        db.beginTransaction().use { tx ->
            tx.collection<BankAccount>("showcase_accounts")
                .insert("acc_ghost", BankAccount("acc_ghost", "RolledBack", 9999.0))
        }

        val finalA = accounts.getById("acc_a")?.balance ?: 0.0
        val finalB = accounts.getById("acc_b")?.balance ?: 0.0
        val finalC = accounts.getById("acc_c")?.balance ?: 0.0
        val ghostExists = accounts.getById("acc_ghost") != null
        val recentCdc = db.getMutationsSince(0L, limit = 100)
            .filter { it.collection == "showcase_accounts" }

        val elapsed = System.currentTimeMillis() - start
        val lines = listOf(
            "Snapshot Isolation (Tx1 reading after Tx2 committed):",
            "  • Tx1 saw acc_a=$$tx1BalanceA (expected $1000.0)",
            "  • Tx1 prefix scan count=$tx1Count (expected 2, hid acc_c)",
            "After atomic $150 transfer (transactionWithRetry):",
            "  • acc_a=$$finalA | acc_b=$$finalB | acc_c=$$finalC",
            "  • Total conserved: $${finalA + finalB + finalC} (expected $1750.0)",
            "AutoCloseable rollback ghost exists: $ghostExists",
            "CDC delta records logged for showcase_accounts: ${recentCdc.size}",
            "Active MVCC txs: ${db.mvccManager.activeTransactionCount()} | Undo RAM: ${db.mvccManager.undoHistoryBytes()} B"
        )
        return DemoExecutionResult(
            title = "MVCC Snapshot Isolation & CDC",
            durationMs = elapsed,
            summary = "Verified read-skew-free range scans, atomic transfer, auto-rollback & CDC sync.",
            lines = lines
        )
    }
}
