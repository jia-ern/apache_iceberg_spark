# Iceberg Time Travel
- time travel allows to specify any valid historical snapshot to be queried (id, timestamp)

## Apache spark
```
SELECT * FROM nessie.hr.eployees TIMESTAMP AS OF '2000-01-01 01:22:00';

SELECT * FROM nessie.hr.eployees VERSION AS OF 123456789;

# seconds
SELECT * FROM nessie.hr.eployees TIMESTAMP AS OF 49912686;
```

## Apache spark dataframe
```
df = spark.read \
        .option("as-of-timestamp", "499162") \
        .format("iceberg) \
        .load("nessie/hr/employee")

df = spark.read \
        .option("snapshot-id", 123456789) \
        .format("iceberg) \
        .load("nessie/hr/employee")
```

## Dremio
```
SELECT * FROM nessie.hr.eployees AT TIMESTAMP '2000-01-01 01:22:00';

SELECT * FROM nessie.hr.eployees AT SNAPSHOT '123456789';
```
