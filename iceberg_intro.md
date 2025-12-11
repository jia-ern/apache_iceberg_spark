Open table formats (OTF)
- a specification for organizing a collection of files containing the same information such that they are presented as a single “table.”
- a solution that leverages distributed computing & distributed object stores to provide capabilities that exceed what is possible with a Data Warehouse. 
- Apache Hudi (Uber), Delta Lake (Databricks), Apache Iceberg (Netflix)

Apache Iceberg specification, we need 3 things:
1. A catalog: keep track of all metadata files involved.
2. A processing engine: behave like a query engine.
3. A high-speed, scalable storage solution for all the data files involved. (Ideally, the catalog uses object storage for metadata files as well - but this is not a requirement within the Apache Iceberg specification.)

![image info](./images/apache_iceberg.png)
![image info](./images/iceberg_architecture_diagram.png)

As a programmer, 
- will issue commands to the compute node for creating tables, inserting data into tables, and querying tables. 
- After a request is made to the compute node, it use the catalog to determine the files in play and then query object storage to retrieve these files.

![image info](./images/minio.png)

MinIO
- open-source, high-performance object storage system that is fully compatible with Amazon S3 API.
- used as a storage backend for data lakes, providing scalable & reliable storage for large datasets.
- Apache Iceberg stores its table data (Parquet, ORC, Avro files) & metadata files in object storage.
- a performant object storage 
    - 349 GB/s GET
    - 177 GB/s PUT on 32 nodes of NVMe
- capable of backing even the most demanding datalake, analytics & AI/ML workloads. 
- Data is written to MinIO with strong consistency, with immutable objects. 
- All objects are protected with inline erasure-code, bitrot hashing and encryption.


Iceberg REST Catalog 
- a REST-based API designed to manage table metadata & perform catalog operations in Apache Iceberg

Nessie 
- optional enhancement for Apache Iceberg
- acts as a transactional catalog
- tracks the current metadata location of Apache Iceberg tables 
- version control system for Apache Iceberg - maintains a commit history of entire catalog, which like git can be branched, tagged and merged enabling:
    - Isolation of ETL on a branch
    - Executing Queries on Multiple tables and publishing them simultaneously
    - Rolling back the entire catalog
    - Tagging the particular state of the entire catalog
    - ability to establish access control rules that travel with the catalog, not the engine
