# Iceberg Maintenance Operation
## Compaction
1. Compaction in Apache spark (rewrite_data_files)
```
spark.sql("""
CALL nessie.system.rewrite_data_files(
    table => 'hr.employee'
);
""")
```

1.1 Compaction With Sorting
```
spark.sql("""
CALL nessie.system.rewrite_data_files(
    table => 'hr.employee'
    strategy => 'sort'
    sort_order => 'id ASC NULLs LAST, name ASC NULLS FIRST'
);
""")
```

1.2 Compaction With zorder Sorting
```
spark.sql("""
CALL nessie.system.rewrite_data_files(
    table => 'hr.employee'
    strategy => 'sort'
    sort_order => 'zorder(id, name)'
);
""")
```

1.3 Compaction With Customization
```
spark.sql("""
CALL nessie.system.rewrite_data_files(
    table => 'hr.employee'
    options => map('min-input-files', '5', 'max-concurrent-file-group-rewrites', '10')
);
""")
```

1.4 Compaction With Filter
```
spark.sql("""
CALL nessie.system.rewrite_data_files(
    table => 'hr.employee'
    where => 'department = "Engineering"'
);
""")
```

1.5 Compaction With OPTIMIZE
```
OPTIMIZE TABLE <nessie.hr.eployees>;
```

1.6 Compaction With OPTIMIZE for specific partition
```
OPTIMIZE TABLE nessie.hr.eployees
    REWRITE DATA USING BIN_PACK(
        MIN_FILE_SIZE_MB = 100,
        MAX_FILE_SIZE_MB = 1000
    )
    FOR PARTITIONS department = 'Engineering';
```

## Snaption Expiration
- Set data rentention rules and expires snapshots
- No longer able to time travel to recover

1. Deletes the metadata of snapshots 
2. Deletes Unreferenced Data Files

1.1 Expire the snapshots if before 2023-01-01 and set to remain only the last 100 snapshots 
```
spark.sql("""
    CALL nessie.system.expire_snapshots(
        table => 'hr.eployees'
        older than => TIMESTAMP '2023-01-01 00:00:00'
        retain_last => 100
    )
""");
```

1.2 Expire the specific snapshots using snapshot_ids
```
spark.sql("""
    CALL nessie.system.expire_snapshots(
        table => 'hr.eployees'
        snapshot_ids => ARRAY(123, 456, 789)
    )
""");
```

1.3 Expire using Dremio - Vacuum
```
VACUUM TABLE table_name
    EXPIRE SNAPSHOTS older_than CURRENT_DATE - INTERVAL '30' DAY retain_last 50;
```

1.4 Vacuum Nessie Catalog
```
VACUUM CATALOG Nessie;
```

# Spark Maintenance Operation
## Optimization
1.1 zorder sorting
- Z-Order Optimize sorts data based on the columns specified, clustering related information together in the same set of files. 
- a static optimization = needs to be periodically re-applied as new data is ingested.
```
from pyspark.sql import SparkSession

data_path = "/mnt/delta/your_data"
df = spark.read.format("csv").load(data_path)

# Perform Z-Order Optimize
df.write.format("delta").mode("overwrite").save(data_path)
spark.sql("OPTIMIZE delta.`{}` ZORDER BY (column1, column2)".format(data_path))
```

1.2 Perform Optimize Compaction
```
spark.sql("OPTIMIZE delta.`{}`".format(data_path))
```

1.3  Liquid Clustering 
- monitors data access patterns & reorganizes data in the background
- ensuring the most relevant data is co-located. 
- continuous & adapts to new data and changing query patterns.
- more complex and typically managed through advanced configurations & automated processes within Databricks. 
- basic setup involves configuring the Delta table for continuous optimization.
 
```
# Enable Delta Change Data Feed
spark.sql("ALTER TABLE delta.`{}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)".format(data_path))

# Example code to simulate continuous optimization
spark.sql("OPTIMIZE delta.`{}`".format(data_path))
```

## Optimization with expiring snapshots
A snapshot in Delta Lake = the state of the table at a specific version, including:
- schema of the table at that version.
- Metadata information (e.g., partitioning and configurations).
- list of data files (parquet files) that correspond to the data at that version.

1.1 Vacuum deletes only the data files (not the entire snapshot)
```
VACUUM table_name   -- vacuum files not required by versions older than the default retention period

VACUUM table_name DRY RUN    -- do dry run to get the list of files to be deleted
```

| Feature | Iceberg (expire_snapshots) | Delta Lake (VACUUM) |
| :-- | :-- | :-- |
| Metadata Expiration | Removes metadata (snapshots) directly. | Delta lacks a direct API to remove metadata other than letting it naturally expire through transactions. |
| Physical File Expiration | Removes orphaned/unreferenced data files during snapshot expiration. | Focuses purely on physical file cleanup unrelated to table snapshots. |
| Granularity | Can target snapshot metadata by timestamp or retention count. | Requires manual control or configuration changes for metadata expiration. |