# KoreDB ProGuard Rules
# These rules are automatically applied to apps that consume KoreDB.

# Keep the public API for the database and collections
-keep class com.pankaj.koredb.db.KoreDatabase { *; }
-keep class com.pankaj.koredb.db.KoreAndroid { *; }
-keep class com.pankaj.koredb.core.KoreCollection { *; }
-keep class com.pankaj.koredb.core.KoreQuery { *; }
-keep class com.pankaj.koredb.core.KoreVectorCollection { *; }
-keep class com.pankaj.koredb.core.VectorCollectionConfig { *; }
-keep class com.pankaj.koredb.core.VectorCollectionConfig$Builder { *; }
-keep class com.pankaj.koredb.hnsw.VectorFilterBuilder { *; }
-keep class com.pankaj.koredb.hnsw.VectorFilterKt { *; }
-keep class com.pankaj.koredb.hnsw.FilterPredicate { *; }
-keep class com.pankaj.koredb.hnsw.*Predicate { *; }
-keep enum com.pankaj.koredb.hnsw.DistanceMetric { *; }
-keep class com.pankaj.koredb.core.KoreSerializer { *; }
-keep class com.pankaj.koredb.graph.** { *; }
-keep class com.pankaj.koredb.bridge.** { *; }
-keep class com.pankaj.koredb.fts.** { *; }
-keep class com.pankaj.koredb.crypto.** { *; }
-keep class com.pankaj.koredb.kv.** { *; }
-keep class com.pankaj.koredb.stream.** { *; }
-keep class com.pankaj.koredb.exporter.** { *; }
-keep class com.pankaj.koredb.engine.mvcc.** { *; }
-keep class com.pankaj.koredb.compression.** { *; }
-keep class com.pankaj.koredb.foundation.** { *; }
-keep class com.pankaj.koredb.core.SimdVectorMath { *; }
-keep class com.pankaj.koredb.hnsw.ProductQuantizer { *; }
-keep class com.pankaj.koredb.hnsw.ScalarQuantizer { *; }
-keep class com.pankaj.koredb.hnsw.BinaryQuantizer { *; }
-keep class com.pankaj.koredb.ai.** { *; }
-keep @interface com.pankaj.koredb.core.KoreIndex { *; }
-keep @interface com.pankaj.koredb.core.KoreCompositeIndex { *; }
-keep @interface com.pankaj.koredb.core.KoreCompositeIndexes { *; }
-keep @interface com.pankaj.koredb.core.KoreNumericIndex { *; }
-keep @interface com.pankaj.koredb.core.KoreSearchable { *; }
-keep @interface com.pankaj.koredb.core.KoreProperty { *; }
-keep class com.pankaj.koredb.cdc.** { *; }
-keep class com.pankaj.koredb.engine.IntegrityVerifier { *; }
-keep class com.pankaj.koredb.engine.IntegrityReport { *; }
-keep class com.pankaj.koredb.engine.KoreDBMetrics { *; }
-keep class com.pankaj.koredb.engine.KoreDBException { *; }
-keep class com.pankaj.koredb.engine.CorruptionException { *; }
-keep class com.pankaj.koredb.engine.DatabaseLockedException { *; }
-keep class com.pankaj.koredb.engine.DiskSpaceExhaustedException { *; }
-keep class com.pankaj.koredb.engine.DurabilityPolicy { *; }
-keep class com.pankaj.koredb.engine.DurabilityPolicy$* { *; }
-keep class com.pankaj.koredb.engine.CompactionFilter { *; }
-keep class com.pankaj.koredb.engine.BiTemporalCompactionFilter { *; }
-keep class com.pankaj.koredb.engine.BackupMetadata { *; }
-keep class com.pankaj.koredb.engine.BackupRestoreException { *; }
-keep enum com.pankaj.koredb.foundation.SSTableIoMode { *; }
-keep class com.pankaj.koredb.core.DocumentCache { *; }
-keep class com.pankaj.koredb.core.GroupReportRow { *; }
-keep class com.pankaj.koredb.core.GroupedReportQuery { *; }
-keep class com.pankaj.koredb.core.ReportAggregationBuilder { *; }
-keep class com.pankaj.koredb.core.ReportAggregationSpec { *; }
-keep class com.pankaj.koredb.core.TimeBucket { *; }
-keep class com.pankaj.koredb.core.TimeSeriesBucketRow { *; }
-keep class com.pankaj.koredb.core.TimeSeriesReportQuery { *; }
-keep class com.pankaj.koredb.core.KoreJoinQuery { *; }
-keep class com.pankaj.koredb.core.JoinedRow { *; }
-keep enum com.pankaj.koredb.core.JoinType { *; }
-keep class com.pankaj.koredb.hnsw.DiskVectorStore { *; }
-keep class com.pankaj.koredb.memory.** { *; }

# Note: com.pankaj.koredb.inspector.** is intentionally NOT kept so R8 removes the
# debug-only KoreInspectorServer from release builds when guarded by BuildConfig.DEBUG.

# Prevent R8 from removing the companion objects which contain important constants/helpers
-keepclassmembers class com.pankaj.koredb.engine.KoreDB$Companion { *; }
-keepclassmembers class com.pankaj.koredb.foundation.SSTable$Companion { *; }
