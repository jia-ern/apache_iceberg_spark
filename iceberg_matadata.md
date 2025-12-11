# Iceberg Metadata Tables
- use SQL to better understand the state of your tables
- EG: How many files in each partition

![image info](./images/metadata_p1.png)
![image info](./images/metadata_p2.png)
![image info](./images/metadata_p3.png)

## Querying the Tables in Spark
```
-- Query the history of the table
SELECT * FROM nessie.hr.employees.history;

-- Query the metadata log entries of the table
SELECT * FROM nessie.hr.employees.metadata_log_entries;

-- Query the valid snapshots for the table
SELECT * FROM nessie.hr.employees.snapshots;

-- Query the manifest entries for both data and delete files of the table
SELECT * FROM nessie.hr.employees.entries;

-- Query the current files of the table
SELECT * FROM nessie.hr.employees.files;

-- Query the current file manifests of the table
SELECT * FROM nessie.hr.employees.manifests;

-- Query the current partitions of the table
SELECT * FROM nessie.hr.employees.partitions;

-- Query all positional delete files from the current snapshot of the table
SELECT * FROM nessie.hr.employees.position_deletes;

-- Query all data files and their metadata across all snapshots of the table
SELECT * FROM nessie.hr.employees.all_data_files;

-- Query all delete files and their metadata across all snapshots of the table
SELECT * FROM nessie.hr.employees.all_delete_files;

-- Query all manifest entries from all snapshots for both data and delete files of the table
SELECT * FROM nessie.hr.employees.all_entries;

-- Query all manifest files of the table
SELECT * FROM nessie.hr.employees.all_manifests;

-- Query the known snapshot references for the table
SELECT * FROM nessie.hr.employees.refs;
```

## Querying in Dremio
```
-- Querying the data files metadata of an Iceberg table
SELECT * 
FROM TABLE(table_files('nessie.hr.employees'));

-- Querying the history of an Iceberg table
SELECT * 
FROM TABLE(table_history('nessie.hr.employees'));

-- Querying the manifests metadata of an Iceberg table
SELECT * 
FROM TABLE(table_manifests('nessie.hr.employees'));

-- Querying the partitions statistics of an Iceberg table
SELECT * 
FROM TABLE(table_partitions('nessie.hr.employees'));

-- Querying the snapshots metadata of an Iceberg table
SELECT * 
FROM TABLE(table_snapshot('nessie.hr.employees'));
```