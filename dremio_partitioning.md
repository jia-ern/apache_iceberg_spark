# Dremio Reflection
When a Reflection is created, it generates an Apache Iceberg-based representation of the data within the data lake configured in Dremio. 
- when this dataset or its child views are queried, Dremio assesses each associated Reflection to determine if using it could yield faster query results.

**Type:**
1. Raw Reflections: aka. materialized views
- selectively materialize specific columns, custom sorting, partitioning rules
2. Aggregate Reflections: aka. OLAP cubes
- designed to pre-compute and store aggregated data based on specified measures and dimensions
3. External Reflections
- allows for the manual creation of materializations outside of Dremio. 
- These external datasets can then be registered within Dremio & used to accelerate queries against specific datasets
- further enhancing flexibility & performance of Dremio’s data management capabilities.

**Type of behavior:**
1. Live Reflections
- automatically trigger a refresh whenever the underlying Iceberg table is updated.
2. Incremental Reflections
- ensure only changed data is processed during refreshes
- keeps reflection refresh process lightweight & minimizes compute costs
- can maintain MAX freshness of data with minimal performance impact

## Best Practices for Reflection and Partition Optimization
EG: Create a reflection on a join between Table A, Table B, Table C
- Table A & Table B are Iceberg tables
- Table C is not Iceberg tables.

Ensures that the expensive join between Table A and Table B is processed only once and benefits from live & incremental refreshes, rather than being fully recomputed each time you refresh the reflection on the final dataset involving Table C. 
- keep query acceleration efficient, minimizing both compute costs and query times.

**Best Practice:**
1. Join Table A and Table B.
2. Create a reflection on this join, optimizing for this specific operation.
3. Join this reflected view with Table C and create a separate reflection for this final result.

**When to use Reflection:**
1. Minimizing Pushdowns
- When Dremio connects to external databases / data warehouses -> pushes down initial queries to these source systems. 
- Dremio can eliminate the need for these pushdowns with reflections on datasets.
- helps scale them without overloading them with analytical queries.

2. Materializing Joins: 
- Joins can be resource-intensive (different sources)
- Instead of reflecting individual source tables, a view representing a join can be a valuable alternative. 
- EG: 
 - `view_a` = a join of 2 tables & is the basis for `view_b`, `view_c`, `view_d`
 - reflecting `view_a` can accelerate queries across all 4 views, simplifying & data handling & improving performance.
