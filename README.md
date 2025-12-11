Reference: https://github.com/developer-advocacy-dremio/iceberg-modules-repo/blob/main/course-2/hands-on-spark.md

To run this project
Docker:
1. Run Nessie & MinIO
```
docker compose up id minio nessie
```

To access Spark notebook:
2. Run Spark
```
docker compose up spark
```

3. In spark notebook, modify the ip address for Nessie & MinIO

Get the 
```
docker network ls
```

Inspect the network with 
```
docker network inspect <network_name>
```

To access MinIO: http://localhost:9001/login
