package com.pankaj.koredb

import android.app.Application
import android.util.Log
import androidx.room.Room
import com.pankaj.koredb.db.KoreAndroid
import com.pankaj.koredb.db.KoreDatabase
import com.pankaj.koredb.engine.BiTemporalCompactionFilter
import com.pankaj.koredb.engine.DurabilityPolicy
import com.pankaj.koredb.foundation.SSTableIoMode
import com.pankaj.koredb.inspector.KoreInspectorServer

class MyApplication : Application() {

    lateinit var database: KoreDatabase
    var inspectorServer: KoreInspectorServer? = null

    // Retained solely for existing Room-vs-KoreDB benchmark tests in androidTest/test
    lateinit var roomDatabase: AppDatabase

    override fun onCreate() {
        super.onCreate()

        database = KoreAndroid.builder(this, "koredb_showcase.db")
            .withDurability(DurabilityPolicy.PeriodicSync(intervalMs = 100L))
            .withIoMode(SSTableIoMode.AUTO)
            .blockCacheSizeMb(16)
            .maxDocumentCacheMb(8)
            .withCompactionFilter(BiTemporalCompactionFilter())
            .build()

        // Start loopback-only live inspector (adb forward tcp:8787 tcp:8787)
        inspectorServer = runCatching {
            database.startInspector(port = 8787, readOnly = false).also { server ->
                Log.i(
                    "KoreDBShowcase",
                    "KoreInspectorServer listening on 127.0.0.1:${server.boundPort} — run: adb forward tcp:${server.boundPort} tcp:${server.boundPort}"
                )
            }
        }.onFailure { err ->
            Log.w("KoreDBShowcase", "Could not start KoreInspectorServer: ${err.message}")
        }.getOrNull()

        roomDatabase = Room.databaseBuilder(
            applicationContext,
            AppDatabase::class.java,
            "room_notes_db"
        ).fallbackToDestructiveMigration().build()
    }

    override fun onTerminate() {
        super.onTerminate()
        database.close()
        roomDatabase.close()
    }
}
