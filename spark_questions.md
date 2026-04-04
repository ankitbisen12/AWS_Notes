# PySpark Interview Questions and Answers

## PySpark Basics and RDDs

### Q1. What is the difference between RDD, DataFrame, and Dataset?

**Explanation**: This fundamental question tests understanding of Spark's core data abstractions and their evolution. Each represents a different level of abstraction in Spark's API hierarchy, with trade-offs between performance, type safety, and ease of use.

**RDD (Resilient Distributed Dataset):**
- **Low-level API, schema-less**: RDDs are the original Spark abstraction, representing distributed collections of objects without schema information
- **Provides compile-time type safety**: Since RDDs work with strongly-typed objects, type errors are caught at compile time
- **Best for unstructured data**: Ideal when dealing with text, logs, or data without predefined structure
- **More control over data processing**: Fine-grained control over data transformations and physical data layout

```python
# RDD Example
rdd = spark.sparkContext.parallelize([1, 2, 3, 4, 5])
filtered_rdd = rdd.filter(lambda x: x > 3)
```

**DataFrame:**
- **Higher-level API with schema**: DataFrames add a schema on top of RDDs, similar to tables in a relational database
- **Provides query optimization through Catalyst Optimizer**: Spark's query optimizer automatically optimizes DataFrame operations
- **Best for structured and semi-structured data**: Perfect for CSV, JSON, Parquet files with known structure
- **Less overhead than RDDs**: More efficient due to schema awareness and optimization

```python
# DataFrame Example
df = spark.createDataFrame([(1, "Alice"), (2, "Bob")], ["id", "name"])
df.filter(df.id > 1).show()
```

**Dataset:**
- **Combines benefits of RDD and DataFrame**: Provides both type safety and performance optimization
- **Provides compile-time type safety and runtime optimization**: Best of both worlds with type checking and Catalyst optimization
- **Available only in Scala/Java, not Python**: Python uses DataFrame API due to dynamic typing limitations
- Provides compile-time type safety and runtime optimization
- Available only in Scala/Java, not Python

### Q2. How does PySpark achieve parallel processing?

**Explanation**: This question tests understanding of Spark's distributed computing architecture and how it leverages cluster resources for parallel execution.

PySpark achieves parallel processing through:

- **Driver-Executor Architecture**: The Driver program orchestrates the overall computation, while Executor processes run tasks in parallel across the cluster. The Driver breaks down transformations into stages and tasks, then schedules them on available Executors.

- **Partitioning**: Data is automatically divided into partitions that can be processed independently. Each partition is processed on a different executor, enabling true parallelism. The number of partitions affects parallelism and performance.

- **Task Scheduling**: Spark's DAG scheduler creates a Directed Acyclic Graph of transformations, splits them into stages, and schedules tasks across executors based on data locality and resource availability.

```python
# Example showing parallel processing
data = range(1, 1001)
rdd = spark.sparkContext.parallelize(data, numSlices=10)  # 10 partitions
squared_rdd = rdd.map(lambda x: x * x)  # Processed in parallel
result = squared_rdd.collect()
```

### Q3. Explain lazy evaluation in PySpark with a real-world analogy.

**Explanation**: This question tests understanding of Spark's execution model and how it optimizes performance through deferred computation. Lazy evaluation is a core concept that distinguishes Spark from eager execution frameworks.

**Lazy Evaluation**: Transformations are not executed immediately. They build a DAG (Directed Acyclic Graph) and only run when an action is called. This allows Spark to optimize the entire computation pipeline before execution.

**Real-world Analogy**: Like a recipe - you gather all ingredients and steps (transformations) but only start cooking when you're ready to eat (action). This allows you to review the entire recipe, optimize steps, and ensure you have everything needed before starting the actual cooking process.

```python
# Lazy evaluation example
rdd = spark.sparkContext.parallelize([1, 2, 3, 4, 5])
# These transformations don't execute yet
mapped_rdd = rdd.map(lambda x: x * 2)
filtered_rdd = mapped_rdd.filter(lambda x: x > 6)
# Action triggers execution
result = filtered_rdd.collect()  # Only now does computation happen
```

### Q4. What is SparkContext, and why is it important?

**Explanation**: This question tests understanding of Spark's entry point and cluster management. SparkContext is the foundation for any Spark application and understanding its role is crucial for distributed computing.

**SparkContext** is the entry point to Spark functionality. It coordinates Spark applications and manages cluster resources. SparkContext establishes a connection to the Spark cluster, negotiates resources with the cluster manager, and coordinates the execution of tasks across the cluster. It's the central hub that manages the entire lifecycle of a Spark application.

```python
from pyspark import SparkContext, SparkConf

# Creating SparkContext
conf = SparkConf().setAppName("MyApp").setMaster("local[*]")
sc = SparkContext(conf=conf)

# Using SparkContext
rdd = sc.parallelize([1, 2, 3, 4, 5])

# Stop SparkContext
sc.stop()
```

### Q5. How do you handle large file processing in PySpark?

**Explanation**: This practical question tests knowledge of performance optimization techniques for big data scenarios. Large file processing requires understanding of memory management, parallelism, and efficient I/O operations.

Key strategies for large file processing include: proper partitioning to distribute work across the cluster, using appropriate file formats like Parquet or ORC for better compression and performance, implementing memory-efficient operations, and leveraging Spark's built-in optimizations like predicate pushdown and column pruning.

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("LargeFileProcessing").getOrCreate()

# Read large files with proper configuration
df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .option("maxRecordsPerFile", 1000000) \
    .csv("large_file.csv")

# Process in partitions
df.repartition(100) \
  .write \
  .mode("overwrite") \
  .parquet("output.parquet")
```

### Q6. What is the difference between actions and transformations in PySpark?

**Explanation**: This fundamental concept question tests understanding of Spark's execution model. The distinction between transformations and actions is central to how Spark achieves performance optimization through lazy evaluation.

**Transformations**: Lazy operations that create new RDD/DataFrame. These operations build up the computation plan but don't execute immediately. Examples include `map()`, `filter()`, `flatMap()`, `union()`, `join()`. Transformations are always lazy, allowing Spark to optimize the entire pipeline.

**Actions**: Eager operations that trigger computation. These operations force the execution of all pending transformations to produce results. Examples include `collect()`, `count()`, `first()`, `take()`, `save()`. Actions are the only way to get results from Spark computations.

```python
# Transformations (lazy)
rdd = spark.sparkContext.parallelize([1, 2, 3, 4, 5])
mapped = rdd.map(lambda x: x * 2)
filtered = mapped.filter(lambda x: x > 6)

# Actions (trigger computation)
result = filtered.collect()  # Executes all transformations
count = filtered.count()     # Executes all transformations again
```

### Q7. How does Spark handle data partitioning in distributed environments?

**Explanation**: This question tests understanding of Spark's distributed data management and performance optimization. Proper partitioning is crucial for achieving good performance in distributed computing environments.

Spark handles data partitioning by automatically dividing data into partitions that can be processed in parallel across the cluster. Partitions are the basic units of parallelism in Spark. Understanding how to control partitioning through `repartition()` and `coalesce()` operations, and how to use partitioning strategies like hash partitioning and range partitioning, is essential for optimizing Spark jobs. Partitioning affects data locality, shuffle operations, and overall job performance.

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Partitioning").getOrCreate()

# Control partitioning
df = spark.read.csv("data.csv", header=True)

# Repartition - creates equal-sized partitions (expensive)
df_repartitioned = df.repartition(10)

# Coalesce - reduces partitions (cheaper)
df_coalesced = df.coalesce(5)

# Partition by column for better performance
df_partitioned = df.write \
    .partitionBy("department") \
    .mode("overwrite") \
    .parquet("partitioned_data")
```

### Q8. Explain the concept of fault tolerance in PySpark.

**Explanation**: This question tests understanding of Spark's reliability mechanisms and how it handles failures in distributed environments. Fault tolerance is a critical feature for production systems.

**Fault Tolerance**: Spark can recover from failures through RDD lineage tracking. Spark maintains the lineage graph of each RDD, which records the sequence of transformations used to create it. If a partition is lost due to node failure, Spark can automatically recompute it using the lineage information. This approach eliminates the need for data replication and provides efficient fault tolerance. Understanding lineage, checkpointing, and recovery mechanisms is crucial for building reliable Spark applications.

```python
# Spark maintains lineage graph for fault tolerance
rdd = spark.sparkContext.parallelize([1, 2, 3, 4, 5])
step1 = rdd.map(lambda x: x * 2)
step2 = step1.filter(lambda x: x > 6)
step3 = step2.map(lambda x: x + 1)

# If a partition is lost, Spark can recompute it using lineage
result = step3.collect()
```

### Q9. How do you broadcast variables in Spark, and when should you use them?

**Explanation**: This question tests understanding of Spark's optimization techniques for reducing data transfer and improving performance in distributed operations. Broadcast variables are essential for optimizing join operations and reducing network overhead.

**Broadcast Variables**: Efficient way to share large read-only data across executors. Instead of sending the same data to each executor for every task, broadcast variables are sent once and cached in memory on each executor. This significantly reduces network traffic and improves performance, especially when joining large datasets with smaller lookup tables. Use broadcast variables when you have reference data that needs to be accessed frequently across many tasks.

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("BroadcastExample").getOrCreate()

# Create broadcast variable
lookup_data = {"A": 1, "B": 2, "C": 3}
broadcast_var = spark.sparkContext.broadcast(lookup_data)

# Use broadcast variable in transformations
rdd = spark.sparkContext.parallelize(["A", "B", "C", "D"])
result = rdd.map(lambda x: (x, broadcast_var.value.get(x, 0)))
result.collect()
```

### Q10. What are accumulators in PySpark, and how do they differ from broadcast variables?

**Explanation**: This question tests understanding of Spark's shared variables and their different use cases. Accumulators and broadcast variables serve different purposes in distributed computing - one for aggregating information, the other for distributing it.

**Accumulators**: Variables that can only be added to through associative operations, used for counters and sums. Accumulators are write-only from worker nodes and can only be read by the driver program. They're commonly used for debugging, monitoring, and counting events. Unlike broadcast variables which distribute data from driver to executors, accumulators collect data from executors back to the driver. Accumulators are also fault-tolerant and automatically recovered if tasks fail.

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("AccumulatorExample").getOrCreate()

# Create accumulator
counter = spark.sparkContext.accumulator(0)

# Use accumulator in transformations
rdd = spark.sparkContext.parallelize([1, 2, 3, 4, 5])
rdd.foreach(lambda x: counter.add(x))

print(f"Sum: {counter.value}")
```

## DataFrame and Dataset Operations

### Q11. How do you perform data filtering using PySpark DataFrames?

**Explanation**: This practical question tests knowledge of DataFrame operations and data manipulation techniques. Filtering is one of the most common operations in data processing and understanding the different methods available is fundamental.

Data filtering in PySpark DataFrames can be done using multiple approaches: the `filter()` method (alias `where()`), using column expressions with `col()`, using SQL-style string expressions, or directly referencing DataFrame columns. Each method has its advantages - column expressions are type-safe, SQL strings are concise, and direct column references are intuitive. Understanding when to use each method and how to combine multiple conditions is essential for effective data processing.

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder.appName("Filtering").getOrCreate()

# Sample data
data = [("Alice", 25, "Engineering"), 
        ("Bob", 30, "Marketing"),
        ("Charlie", 35, "Engineering")]
df = spark.createDataFrame(data, ["name", "age", "department"])

# Multiple filtering methods
# Method 1: Using col()
filtered1 = df.filter(col("age") > 25)

# Method 2: Using column name string
filtered2 = df.filter("age > 25")

# Method 3: Using DataFrame column
filtered3 = df.filter(df.age > 25)

# Multiple conditions
filtered4 = df.filter((col("age") > 25) & (col("department") == "Engineering"))
```

### Q12. What is the difference between repartition() and coalesce(), and when would you use each?

**Explanation**: This question tests understanding of Spark's partition management and performance optimization. Proper partition control is crucial for achieving optimal performance in distributed processing.

The key difference is that `repartition()` performs a full shuffle to create evenly distributed partitions, while `coalesce()` avoids shuffling when reducing partitions. `repartition()` is expensive but guarantees balanced data distribution, making it suitable when increasing partitions or when data skew is a problem. `coalesce()` is cheaper but may result in uneven partitions, making it ideal for reducing partitions after filtering operations. Understanding this trade-off between performance and data distribution is essential for optimizing Spark jobs.

```python
# repartition() - full shuffle, creates equal partitions
df_repartitioned = df.repartition(10)  # Expensive but balanced

# coalesce() - avoids full shuffle, reduces partitions
df_coalesced = df.coalesce(5)  # Cheaper but may be unbalanced

# When to use:
# repartition(): When increasing partitions or need balanced distribution
# coalesce(): When reducing partitions and want to avoid shuffle
```

### Q13. How do you handle missing or null values in PySpark?

**Explanation**: This question tests data cleaning and preprocessing skills, which are critical in real-world data processing. Handling null values effectively is essential for data quality and accurate analysis.

PySpark provides multiple approaches to handle null values: dropping rows with nulls using `na.drop()`, filling null values with default values using `na.fill()`, or replacing nulls with computed values like column means. The choice depends on the data characteristics and analysis requirements. It's important to first understand the null value patterns in your data before deciding on the appropriate strategy. Proper null handling prevents errors in downstream processing and ensures accurate analytical results.

```python
from pyspark.sql.functions import col, isnan, when, count
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("HandlingNulls").getOrCreate()

# Check for null values
df.select([count(when(isnan(c) | col(c).isNull(), c)).alias(c) for c in df.columns]).show()

# Drop null values
df_dropped = df.na.drop()

# Fill null values
df_filled = df.na.fill({
    "age": 0,
    "name": "Unknown",
    "salary": 50000
})

# Replace null values with column mean
from pyspark.sql.functions import mean
mean_value = df.select(mean(col("age"))).collect()[0][0]
df_filled_mean = df.na.fill({"age": mean_value})
```

### Q14. How can you add a new column to a DataFrame using withColumn()?

**Explanation**: This question tests DataFrame transformation skills and understanding of how to enrich data with derived information. Adding columns is a fundamental operation in data processing pipelines.

The `withColumn()` method is the primary way to add or replace columns in a DataFrame. It supports adding constant values, derived columns based on existing columns, conditional logic using `when()`, mathematical operations, and custom functions through UDFs. Understanding column transformations is essential for feature engineering and data enrichment. The method is immutable - it returns a new DataFrame rather than modifying the original, which aligns with Spark's functional programming paradigm.

```python
from pyspark.sql.functions import col, lit, when
from pyspark.sql.types import IntegerType

# Add constant column
df_with_constant = df.withColumn("country", lit("USA"))

# Add derived column
df_with_age_category = df.withColumn("age_category", 
    when(col("age") < 25, "Young")
    .when(col("age") < 40, "Middle")
    .otherwise("Senior")
)

# Add column using existing columns
df_with_bonus = df.withColumn("salary_with_bonus", 
    col("salary") * 1.1
)

# Add column using custom function
from pyspark.sql.functions import udf
@udf(returnType=IntegerType())
def double_age(age):
    return age * 2 if age else 0

df_with_doubled_age = df.withColumn("doubled_age", double_age(col("age")))
```

### Q15. How do you perform a left join between two DataFrames in PySpark?

**Explanation**: This question tests understanding of relational operations and data integration techniques. Joins are fundamental for combining data from different sources and are essential for most real-world data processing tasks.

Left joins in PySpark can be performed using the `join()` method with `how='left'` parameter. This operation returns all records from the left DataFrame and matched records from the right DataFrame, with nulls for non-matching records. Understanding join types, join conditions, and performance optimization (like broadcast joins) is crucial. PySpark supports both equi-joins (using column names) and non-equi-joins (using column expressions), making it flexible for various data integration scenarios.

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("JoinExample").getOrCreate()

# Create sample DataFrames
employees = spark.createDataFrame([
    (1, "Alice", "Engineering"),
    (2, "Bob", "Marketing"),
    (3, "Charlie", "Engineering")
], ["id", "name", "department"])

salaries = spark.createDataFrame([
    (1, 75000),
    (2, 65000),
    (4, 80000)  # Note: ID 4 doesn't exist in employees
], ["id", "salary"])

# Left join
left_joined = employees.join(salaries, on="id", how="left")
left_joined.show()

# Left join with different column names
departments = spark.createDataFrame([
    ("Engineering", "Tech"),
    ("Marketing", "Sales")
], ["dept_name", "category"])

left_joined_diff = employees.join(
    departments,
    employees.department == departments.dept_name,
    "left"
)
```

### Q16. What are temporary views in PySpark, and how do they differ from global temporary views?

**Explanation**: This question tests understanding of Spark SQL integration and how to bridge DataFrame operations with SQL queries. Temporary views are essential for mixed-paradigm development.

Temporary views allow DataFrames to be queried using SQL syntax, enabling developers to leverage their SQL knowledge within Spark applications. The key difference is scope: temporary views are session-scoped and disappear when the session ends, while global temporary views are cross-session and persist across different Spark sessions within the same application. Global views are stored in the `global_temp` database and must be accessed with the fully qualified name. Understanding when to use each type is important for application design and data sharing.

```python
# Create temporary view (session-scoped)
df.createOrReplaceTempView("employees_temp")

# Query temporary view
result = spark.sql("SELECT * FROM employees_temp WHERE age > 25")

# Create global temporary view (cross-session)
df.createOrReplaceGlobalTempView("employees_global")

# Query global temporary view (requires global_temp database)
result_global = spark.sql("SELECT * FROM global_temp.employees_global")

# Difference:
# - Temporary view: Available only within current Spark session
# - Global temporary view: Available across all sessions, tied to system database
```

### Q17. How do you use window functions in PySpark for advanced analytics?

**Explanation**: This question tests advanced analytical capabilities and understanding of complex data operations. Window functions enable sophisticated analytics that go beyond simple aggregations.

Window functions perform calculations across a set of table rows that are related to the current row. They're essential for ranking, running totals, moving averages, and comparative analysis. The key components are the window specification (defining partitioning and ordering) and the window function (like rank, lag, lead, or aggregate). Understanding window functions is crucial for business intelligence, time-series analysis, and complex reporting where you need to compare values across different rows while maintaining row-level detail.

```python
from pyspark.sql import Window
from pyspark.sql.functions import row_number, rank, dense_rank, lag, lead, sum as _sum

# Define window specification
window_spec = Window.partitionBy("department").orderBy(col("salary").desc())

# Row number within each department
df_with_row_num = df.withColumn("row_num", row_number().over(window_spec))

# Rank within each department
df_with_rank = df.withColumn("rank", rank().over(window_spec))

# Dense rank (no gaps)
df_with_dense_rank = df.withColumn("dense_rank", dense_rank().over(window_spec))

# Lag/Lead functions
window_spec_lag = Window.partitionBy("department").orderBy("hire_date")
df_with_lag = df.withColumn("prev_salary", lag("salary").over(window_spec_lag))

# Running total
window_spec_total = Window.partitionBy("department").orderBy("date").rangeBetween(Window.unboundedPreceding, 0)
df_with_running_total = df.withColumn("running_total", _sum("sales").over(window_spec_total))
```

### Q18. How can you register a UDF (User-Defined Function) in PySpark?

**Explanation**: This question tests extensibility and custom logic implementation. UDFs allow developers to bring custom Python logic into Spark operations.

UDFs enable custom transformations that aren't available in built-in Spark functions. They can be registered for use in DataFrame operations or SQL queries. While UDFs provide flexibility, they're generally slower than built-in functions due to serialization overhead. Understanding when to use UDFs versus built-in functions, how to optimize UDF performance (using pandas UDFs for better performance), and how to handle type safety is important for extending Spark's capabilities. UDFs bridge the gap between Spark's optimized functions and custom business logic.

```python
from pyspark.sql.functions import udf
from pyspark.sql.types import IntegerType, StringType

# Define Python function
def categorize_age(age):
    if age < 25:
        return "Young"
    elif age < 40:
        return "Middle"
    else:
        return "Senior"

# Register UDF
age_udf = udf(categorize_age, StringType())

# Use UDF
df_with_category = df.withColumn("age_category", age_udf(col("age")))

# Register UDF for SQL use
spark.udf.register("categorize_age_sql", categorize_age, StringType())

# Use in SQL
df_sql = spark.sql("SELECT *, categorize_age_sql(age) as age_category FROM employees")
```

### Q19. What is the difference between persist() and cache()?

**Explanation**: This question tests performance optimization and memory management strategies. Understanding caching is crucial for optimizing iterative algorithms and repeated operations.

`cache()` is a shorthand for `persist()` with `StorageLevel.MEMORY_ONLY`, while `persist()` offers multiple storage levels including memory-only, disk-only, memory-and-disk, and serialized options. The choice affects performance, memory usage, and fault tolerance. Caching is essential for DataFrames used multiple times in an application, as it avoids recomputation. Understanding storage levels, when to unpersist, and how caching interacts with lazy evaluation is fundamental for building efficient Spark applications.

```python
# cache() is shorthand for persist(StorageLevel.MEMORY_ONLY)
df_cached = df.cache()  # Stores in memory only

# persist() offers more storage options
from pyspark.storagelevel import StorageLevel

df_persisted = df.persist(StorageLevel.MEMORY_AND_DISK)  # Memory + disk
df_persisted_disk = df.persist(StorageLevel.DISK_ONLY)   # Disk only
df_persisted_memory = df.persist(StorageLevel.MEMORY_ONLY_SER)  # Serialized memory

# Unpersist to free memory
df.unpersist()
```

### Q20. How do you read and write data in Parquet, CSV, and JSON formats in PySpark?

**Explanation**: This practical question tests data ingestion and output skills, which are fundamental for any data pipeline. Understanding different file formats and their trade-offs is essential.

PySpark supports multiple file formats with different characteristics: Parquet is columnar and optimized for analytics, CSV is human-readable but less efficient, and JSON is flexible but verbose. Each format has specific options for headers, schemas, compression, and partitioning. Understanding format selection, performance implications, and configuration options is crucial for building efficient data pipelines. Proper format choice and configuration can significantly impact query performance and storage costs.

```python
# Reading data
# Parquet
df_parquet = spark.read.parquet("data.parquet")

# CSV
df_csv = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv("data.csv")

# JSON
df_json = spark.read \
    .option("multiline", "true") \
    .json("data.json")

# Writing data
# Parquet
df.write.mode("overwrite").parquet("output.parquet")

# CSV
df.write.mode("overwrite") \
    .option("header", "true") \
    .csv("output.csv")

# JSON
df.write.mode("overwrite").json("output.json")

# Partitioned write
df.write.mode("overwrite") \
    .partitionBy("department") \
    .parquet("partitioned_output")
```

## Spark SQL and Query Optimization

### Q21. How do you run SQL queries on a DataFrame in PySpark?

**Explanation**: This question tests understanding of Spark SQL integration and the ability to leverage SQL skills within Spark applications. This is crucial for developers transitioning from traditional databases to big data processing.

Running SQL queries on DataFrames in PySpark involves creating temporary views from DataFrames, then using the `spark.sql()` method to execute SQL queries against those views. This enables developers to use familiar SQL syntax for complex data transformations, aggregations, and joins. The integration allows mixing DataFrame API and SQL within the same application, providing flexibility for different use cases. Understanding this integration is essential for building applications that leverage both programmatic and declarative data processing approaches.

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("SQLQueries").getOrCreate()

# Create temporary view
df.createOrReplaceTempView("employees")

# Run SQL queries
result1 = spark.sql("SELECT * FROM employees WHERE age > 25")
result2 = spark.sql("""
    SELECT department, 
           AVG(salary) as avg_salary,
           COUNT(*) as employee_count
    FROM employees 
    GROUP BY department
""")
result3 = spark.sql("""
    SELECT e.name, e.salary, d.budget
    FROM employees e
    JOIN departments d ON e.department = d.name
    WHERE e.salary > d.budget * 0.8
""")
```

### Q22. What is the purpose of Catalyst Optimizer in Spark SQL?

**Explanation**: This question tests understanding of Spark's internal optimization mechanisms and how SQL queries are optimized for better performance. Understanding Catalyst is key to writing efficient Spark SQL queries.

**Catalyst Optimizer** is Spark SQL's query optimization framework that transforms SQL queries and DataFrame expressions into optimized execution plans. It performs rule-based and cost-based optimization, handling predicate pushdown, column pruning, constant folding, and other optimizations. Catalyst generates optimal physical plans from logical plans, enabling significant performance improvements without user intervention. Understanding how Catalyst works helps developers write more efficient queries and understand query performance characteristics.

```python
# View query plan
df.explain()  # Shows physical plan
df.explain(extended=True)  # Shows logical and physical plans

# Enable query plan visualization
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
```

### Q23. How do you handle schema inference when reading data from external sources?

**Explanation**: This question tests data ingestion skills and understanding of how Spark handles different data formats and structures. Schema management is crucial for data quality and processing efficiency.

Schema inference in PySpark can be handled automatically or explicitly. Automatic inference (`inferSchema=True`) analyzes data to determine types, but can be expensive and may not always infer correctly. Explicit schema definition provides type safety and better performance. For evolving schemas, you can use schema evolution features or handle schema changes programmatically. Understanding when to use each approach and how to handle schema mismatches is essential for building robust data pipelines that can handle real-world data variability.

```python
# Automatic schema inference
df_auto = spark.read.csv("data.csv", header=True, inferSchema=True)

# Explicit schema definition
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

schema = StructType([
    StructField("id", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("age", IntegerType(), True),
    StructField("salary", DoubleType(), True)
])

df_explicit = spark.read.schema(schema).csv("data.csv", header=True)

# Handle schema evolution
from pyspark.sql.functions import from_json, to_json

# Read JSON with schema
json_schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("timestamp", StringType(), True)
])

df_json = spark.read \
    .schema(json_schema) \
    .json("streaming_data")
```

### Q24. What are the different join types in Spark SQL, and when would you use each?

**Explanation**: This question tests understanding of relational operations and their appropriate use cases. Different join types serve different data integration needs and have different performance characteristics.

Spark SQL supports multiple join types: inner join (matching records only), left/right joins (preserve all records from one side), full outer join (preserve all records), semi/anti joins (filtering operations), and cross join (Cartesian product). Each serves different use cases - inner joins for matching data, outer joins for data completeness, semi joins for existence checks, and anti joins for exclusion filtering. Understanding join types and their performance implications is crucial for efficient data integration and query optimization.

```python
# Inner join (default)
inner_joined = df1.join(df2, on="id", how="inner")

# Left join
left_joined = df1.join(df2, on="id", how="left")

# Right join
right_joined = df1.join(df2, on="id", how="right")

# Full outer join
full_joined = df1.join(df2, on="id", how="full")

# Left semi join (like EXISTS)
semi_joined = df1.join(df2, on="id", how="left_semi")

# Left anti join (like NOT EXISTS)
anti_joined = df1.join(df2, on="id", how="left_anti")

# Cross join (Cartesian product)
cross_joined = df1.crossJoin(df2)
```

### Q25. How do you create a persistent table in Spark SQL?

**Explanation**: This question tests understanding of Spark's catalog management and how to create reusable data structures. Persistent tables are essential for building data warehouses and sharing data across applications.

Persistent tables in Spark SQL can be created using DataFrame's `saveAsTable()` method or SQL `CREATE TABLE` statements. Unlike temporary views, persistent tables are stored in Spark's catalog and survive across sessions. They support various formats (Parquet, ORC, etc.), partitioning, and properties. Understanding table management, including DDL operations, data insertion, and table lifecycle management, is essential for building production data platforms and enabling data sharing across different applications and teams.

```python
# Create persistent table from DataFrame
df.write.mode("overwrite").saveAsTable("persistent_employees")

# Create table using SQL
spark.sql("""
    CREATE TABLE IF NOT EXISTS employees (
        id INT,
        name STRING,
        age INT,
        department STRING,
        salary DOUBLE
    )
    USING PARQUET
    PARTITIONED BY (department)
""")

# Insert data into table
spark.sql("""
    INSERT INTO TABLE employees
    VALUES (1, 'Alice', 30, 'Engineering', 75000)
""")

# Query persistent table
result = spark.sql("SELECT * FROM employees WHERE salary > 70000")
```

### Q26. How does dynamic partition pruning improve query performance?

**Explanation**: This question tests advanced optimization techniques and understanding of how Spark optimizes queries with partitioned data. Dynamic partition pruning is a key performance optimization for large-scale queries.

**Dynamic Partition Pruning** optimizes queries by filtering partitions at runtime based on join conditions, rather than scanning all partitions. This is particularly effective when joining a large fact table with a small dimension table, where only specific partitions of the fact table are needed. Spark analyzes the join conditions at runtime and determines which partitions to skip, significantly reducing I/O and processing. Understanding this optimization helps developers design efficient partitioning strategies and write better-performing queries on large datasets.

```python
# Enable dynamic partition pruning
spark.conf.set("spark.sql.dynamicPartitionPruning.enabled", "true")

# Example where dynamic partition pruning helps
# Large fact table partitioned by date
# Small dimension table with specific dates
fact_df = spark.read.parquet("large_fact_table")  # Partitioned by date
dimension_df = spark.read.parquet("small_dimension")

# Join with partition pruning
result = fact_df.join(
    dimension_df,
    fact_df.date_col == dimension_df.date_col
)

# Spark will only read relevant partitions from fact table
```

### Q27. Explain how to use broadcast joins to optimize query performance.

**Explanation**: This question tests join optimization techniques and understanding of how to reduce shuffle operations. Broadcast joins are essential for optimizing queries with small lookup tables.

Broadcast joins optimize performance by sending small tables to all executors, eliminating the need for expensive shuffle operations. This is effective when one table is small enough to fit in memory on each executor. Spark can automatically broadcast tables based on size thresholds, or developers can explicitly broadcast using the `broadcast()` hint or SQL hints. Understanding when to use broadcast joins, size thresholds, and how to monitor broadcast effectiveness is crucial for optimizing join performance in distributed environments.

```python
from pyspark.sql.functions import broadcast

# Automatic broadcast join (based on size)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10MB")

# Manual broadcast join
small_df = spark.read.parquet("small_table")
large_df = spark.read.parquet("large_table")

# Broadcast small table to all executors
broadcast_joined = large_df.join(broadcast(small_df), "join_key")

# Alternative using SQL hint
result = spark.sql("""
    SELECT /*+ BROADCAST(small_table) */ *
    FROM large_table l
    JOIN small_table s ON l.key = s.key
""")
```

### Q28. What is data skew, and how do you handle it in Spark SQL?

**Explanation**: This question tests understanding of common performance issues in distributed computing and how to address them. Data skew is a major cause of performance problems in big data applications.

**Data Skew** occurs when data is unevenly distributed across partitions, causing some tasks to take much longer than others. This leads to inefficient resource utilization and poor performance. Common solutions include salting (adding random prefixes to skewed keys), using skew join optimizations, or implementing custom partitioning strategies. Understanding how to detect data skew, its causes, and various mitigation techniques is essential for building robust and performant Spark applications that handle real-world data distributions.

```python
# Detect data skew
df.groupBy("partition_key").count().orderBy(col("count").desc()).show()

# Handle data skew using salting
from pyspark.sql.functions import concat, lit, rand

# Add salt to skewed key
salted_df = df.withColumn("salted_key", 
    concat(col("skewed_key"), lit("_"), (rand() * 10).cast("int"))
)

# Join with salted data
salted_joined = df1.join(salted_df, df1.key == salted_df.salted_key)

# Alternative: Use skew join optimization
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
```

### Q29. How can you perform aggregations using SQL queries on large datasets?

**Explanation**: This question tests SQL skills and understanding of how to efficiently aggregate large datasets in Spark. Aggregations are fundamental to data analysis and business intelligence.

Aggregations in Spark SQL can range from simple GROUP BY operations to complex window functions and conditional aggregations. For large datasets, performance considerations include proper partitioning, using appropriate aggregate functions, and leveraging Spark's optimization features. Understanding different aggregation patterns, window functions for running totals and rankings, and how to handle large-scale aggregations efficiently is crucial for building analytical applications and reporting systems.

```python
# Basic aggregation
spark.sql("""
    SELECT department, 
           COUNT(*) as employee_count,
           AVG(salary) as avg_salary,
           MAX(salary) as max_salary,
           MIN(salary) as min_salary
    FROM employees
    GROUP BY department
""")

# Window function aggregation
spark.sql("""
    SELECT name, department, salary,
           AVG(salary) OVER (PARTITION BY department) as dept_avg_salary,
           RANK() OVER (PARTITION BY department ORDER BY salary DESC) as salary_rank
    FROM employees
""")

# Complex aggregation with filtering
spark.sql("""
    SELECT department,
           SUM(CASE WHEN experience > 5 THEN salary ELSE 0 END) as senior_salary_total,
           COUNT(CASE WHEN experience <= 5 THEN 1 END) as junior_count
    FROM employees
    GROUP BY department
""")
```

### Q30. How do you enable query caching in Spark SQL?

**Explanation**: This question tests performance optimization techniques and understanding of how to avoid repeated computations. Caching is essential for optimizing iterative algorithms and repeated queries.

Query caching in Spark SQL can be done using SQL commands (`CACHE TABLE`) or DataFrame methods (`cache()`). Caching stores query results in memory for fast access, avoiding recomputation. Different storage levels are available (memory-only, memory-and-disk, etc.). Understanding when to cache, how to manage cached data, and how caching interacts with lazy evaluation is crucial for optimizing Spark applications. Proper caching strategy can dramatically improve performance for workloads with repeated queries or iterative processing.

```python
# Cache table in memory
spark.sql("CACHE TABLE employees")

# Cache with specific storage level
spark.sql("CACHE LAZY TABLE employees OPTIONS ('storageLevel' 'MEMORY_AND_DISK')")

# Check cached tables
spark.sql("SHOW CACHED TABLES").show()

# Uncache table
spark.sql("UNCACHE TABLE employees")

# Cache intermediate results
cached_result = spark.sql("""
    SELECT department, AVG(salary) as avg_salary
    FROM employees
    GROUP BY department
""").cache()

# Use cached result
final_result = cached_result.filter("avg_salary > 70000")
```

## Data Pipeline Scenarios and Real-World Use Cases

### Q31. How would you build an ETL pipeline using PySpark?

**Explanation**: This practical question tests end-to-end data engineering skills and understanding of how to build production data pipelines. ETL is a fundamental pattern in data engineering.

Building an ETL pipeline with PySpark involves three phases: Extract (reading from multiple sources), Transform (cleaning, enriching, and processing data), and Load (writing to target systems). A robust pipeline handles schema evolution, data quality checks, error handling, and monitoring. Understanding how to design scalable, fault-tolerant pipelines that can handle various data formats, implement proper partitioning strategies, and ensure data quality is essential for production data engineering. This tests practical application of multiple PySpark concepts in a real-world scenario.

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, trim, lower
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

spark = SparkSession.builder.appName("ETLPipeline").getOrCreate()

# Extract: Read from multiple sources
def extract_data():
    # Read CSV files
    customers = spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .csv("customers.csv")
    
    # Read JSON data
    orders = spark.read \
        .option("multiline", "true") \
        .json("orders.json")
    
    # Read database table
    products = spark.read \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://db:5432/retail") \
        .option("dbtable", "products") \
        .option("user", "user") \
        .option("password", "password") \
        .load()
    
    return customers, orders, products

# Transform: Clean and process data
def transform_data(customers, orders, products):
    # Clean customer data
    customers_clean = customers \
        .withColumn("email", lower(trim(col("email")))) \
        .withColumn("status", when(col("status").isNull(), "active").otherwise(col("status")))
    
    # Join orders with products
    orders_with_products = orders.join(products, "product_id", "left")
    
    # Calculate order totals
    orders_with_totals = orders_with_products \
        .withColumn("total_amount", col("quantity") * col("price"))
    
    # Join with customers
    final_data = orders_with_totals.join(customers_clean, "customer_id", "left")
    
    return final_data

# Load: Write to destination
def load_data(transformed_data):
    # Write to data warehouse
    transformed_data.write \
        .mode("overwrite") \
        .partitionBy("order_date") \
        .parquet("data_warehouse/sales_orders")
    
    # Write summary to reporting database
    summary = transformed_data \
        .groupBy("customer_id") \
        .agg({"total_amount": "sum", "order_id": "count"})
    
    summary.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://db:5432/reporting") \
        .option("dbtable", "customer_summary") \
        .option("user", "user") \
        .option("password", "password") \
        .mode("overwrite") \
        .save()

# Run ETL pipeline
customers, orders, products = extract_data()
transformed_data = transform_data(customers, orders, products)
load_data(transformed_data)
```

### Q32. How do you handle real-time data processing with Structured Streaming in PySpark?

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, window, count, sum as _sum

spark = SparkSession.builder.appName("StreamingExample").getOrCreate()

# Read streaming data
streaming_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "user_events") \
    .load() \
    .selectExpr("CAST(value AS STRING) as json_data") \
    .select(from_json(col("json_data"), event_schema).alias("data")) \
    .select("data.*")

# Windowed aggregations
windowed_counts = streaming_df \
    .withWatermark("timestamp", "10 minutes") \
    .groupBy(
        window(col("timestamp"), "5 minutes"),
        col("event_type")
    ) \
    .agg(count("*").alias("event_count"))

# Write stream to console
query = windowed_counts \
    .writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="1 minute") \
    .start()

# Write stream to Delta Lake
query_delta = streaming_df \
    .writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "checkpoint") \
    .trigger(processingTime="30 seconds") \
    .start("delta_events")

query.awaitTermination()
```

### Q33. What are the best practices for partitioning data in large datasets?

```python
# 1. Choose appropriate partition columns
# Use high-cardinality columns that are frequently used in filters
df.write \
    .partitionBy("event_date", "country") \
    .mode("overwrite") \
    .parquet("events_partitioned")

# 2. Control partition size (aim for 128MB-1GB per partition)
target_partitions = 1000  # Adjust based on data size
df.repartition(target_partitions, col("user_id"))

# 3. Use bucketing for frequently joined columns
df.write \
    .bucketBy(50, "user_id") \
    .sortBy("timestamp") \
    .mode("overwrite") \
    .saveAsTable("user_events")

# 4. Avoid small files problem
df.coalesce(100) \
  .write \
  .mode("overwrite") \
  .parquet("optimized_output")

# 5. Use dynamic partition pruning
spark.conf.set("spark.sql.dynamicPartitionPruning.enabled", "true")
```

### Q34. How would you debug and optimize a slow-running Spark job?

```python
# 1. Enable query plan analysis
df.explain(extended=True)

# 2. Monitor Spark UI
# Access at http://localhost:4040

# 3. Add logging and metrics
from pyspark.sql.functions import col, count
import time

start_time = time.time()
result = df.groupBy("department").agg(count("*"))
end_time = time.time()
print(f"Query took {end_time - start_time} seconds")

# 4. Check data skew
df.groupBy("partition_key").count().orderBy(col("count").desc()).show(10)

# 5. Optimize configurations
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128MB")

# 6. Use caching for repeated operations
cached_df = df.persist()
try:
    # Multiple operations on cached data
    result1 = cached_df.filter("age > 25").count()
    result2 = cached_df.groupBy("department").count()
finally:
    cached_df.unpersist()

# 7. Profile memory usage
spark.conf.set("spark.executor.memory", "4g")
spark.conf.set("spark.driver.memory", "2g")
```

### Q35. How do you handle schema evolution in PySpark pipelines?

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, lit
from pyspark.sql.types import StructType, StructField, StringType

spark = SparkSession.builder.appName("SchemaEvolution").getOrCreate()

# 1. Handle schema drift with mergeSchema option
# Read with schema evolution
df_evolved = spark.read \
    .option("mergeSchema", "true") \
    .parquet("data_with_evolving_schema")

# 2. Define flexible schema
base_schema = StructType([
    StructField("id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("age", StringType(), True)
])

# 3. Handle new columns gracefully
def handle_schema_evolution(df, expected_schema):
    # Add missing columns with null values
    for field in expected_schema.fields:
        if field.name not in df.columns:
            df = df.withColumn(field.name, lit(None).cast(field.dataType))
    
    # Select only expected columns in order
    return df.select([col(field.name) for field in expected_schema.fields])

# 4. Use Delta Lake for schema evolution
df.write \
    .format("delta") \
    .option("mergeSchema", "true") \
    .mode("overwrite") \
    .save("delta_table")

# 5. Schema validation
def validate_schema(df, expected_schema):
    actual_columns = set(df.columns)
    expected_columns = set(field.name for field in expected_schema.fields)
    
    missing_columns = expected_columns - actual_columns
    extra_columns = actual_columns - expected_columns
    
    if missing_columns:
        print(f"Missing columns: {missing_columns}")
    if extra_columns:
        print(f"Extra columns: {extra_columns}")
    
    return len(missing_columns) == 0
```

### Q36. What is the role of checkpointing in Spark Streaming?

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Checkpointing").getOrCreate()

# 1. Enable checkpointing for fault tolerance
streaming_df = spark.readStream \
    .format("socket") \
    .option("host", "localhost") \
    .option("port", "9999") \
    .load()

# 2. Set checkpoint location
checkpoint_path = "checkpoint/streaming_checkpoint"

# 3. Write stream with checkpointing
query = streaming_df \
    .writeStream \
    .format("parquet") \
    .option("checkpointLocation", checkpoint_path) \
    .outputMode("append") \
    .start("streaming_output")

# 4. Checkpointing benefits:
# - Recover from failures
# - Maintain state across restarts
# - Enable exactly-once semantics

# 5. Checkpoint directory structure
# checkpoint/
# ├── offsets/     # Track processed offsets
# ├── metadata/    # Query metadata
# └── commits/     # Commit information

# 6. Configure checkpointing interval
spark.conf.set("spark.sql.streaming.checkpointLocation", checkpoint_path)
spark.conf.set("spark.sql.streaming.stateStore.providerClass", "rocksdb")
```

### Q37. How can you implement incremental data processing in PySpark?

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, max as _max, lit

spark = SparkSession.builder.appName("IncrementalProcessing").getOrCreate()

# 1. Track last processed timestamp
def get_last_processed_time():
    try:
        # Read last processed time from checkpoint
        checkpoint_df = spark.read.parquet("checkpoint/last_processed")
        return checkpoint_df.collect()[0]["last_timestamp"]
    except:
        return "1970-01-01T00:00:00Z"

# 2. Read only new data
last_time = get_last_processed_time()

new_data = spark.read \
    .format("delta") \
    .option("readChangeFeed", "true") \
    .option("startingVersion", "1") \
    .load("delta_source") \
    .filter(col("timestamp") > lit(last_time))

# 3. Process incremental data
processed_data = new_data \
    .filter(col("status") == "active") \
    .withColumn("processed_at", current_timestamp())

# 4. Update checkpoint
max_timestamp = new_data.agg(_max(col("timestamp"))).collect()[0][0]
checkpoint_df = spark.createDataFrame([(max_timestamp,)], ["last_timestamp"])
checkpoint_df.write.mode("overwrite").parquet("checkpoint/last_processed")

# 5. Merge with existing data
existing_data = spark.read.parquet("processed_output")
final_data = existing_data.union(processed_data)

# 6. Write updated data
final_data.write.mode("overwrite").parquet("processed_output")
```

### Q38. How do you handle large joins between multiple DataFrames?

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import broadcast, col, when

spark = SparkSession.builder.appName("LargeJoins").getInvocationHandler()

# 1. Use broadcast joins for small tables
small_lookup = spark.read.parquet("small_dimension_table")
large_fact = spark.read.parquet("large_fact_table")

result = large_fact.join(broadcast(small_lookup), "join_key")

# 2. Use partitioned joins for large tables
df1 = spark.read.parquet("large_table1").repartition(100, "join_key")
df2 = spark.read.parquet("large_table2").repartition(100, "join_key")

partitioned_join = df1.join(df2, "join_key")

# 3. Handle skew joins
# Add salt to skewed keys
from pyspark.sql.functions import concat, lit, rand

salted_df1 = df1.withColumn("salted_key", 
    concat(col("join_key"), lit("_"), (rand() * 10).cast("int")))
salted_df2 = df2.withColumn("salted_key", 
    concat(col("join_key"), lit("_"), (rand() * 10).cast("int")))

skew_handled_join = salted_df1.join(salted_df2, "salted_key")

# 4. Use incremental joins for very large datasets
def incremental_join(large_df, small_df, batch_size=100000):
    # Process in batches
    total_count = large_df.count()
    processed = 0
    
    results = []
    
    while processed < total_count:
        batch = large_df.limit(batch_size).offset(processed)
        batch_result = batch.join(small_df, "join_key")
        results.append(batch_result)
        processed += batch_size
    
    # Union all results
    from functools import reduce
    from pyspark.sql import DataFrame
    
    final_result = reduce(DataFrame.union, results)
    return final_result

# 5. Optimize join configuration
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "50MB")
spark.conf.set("spark.sql.join.preferSortMergeJoin", "false")
spark.conf.set("spark.sql.adaptive.enabled", "true")
```

### Q39. What is the difference between batch processing and stream processing in Spark?

```python
# Batch Processing
def batch_processing():
    # Process entire dataset at once
    batch_df = spark.read.parquet("historical_data")
    
    # Transformations
    result = batch_df \
        .groupBy("category") \
        .agg({"amount": "sum", "transactions": "count"})
    
    # Write once
    result.write.mode("overwrite").parquet("batch_results")

# Stream Processing
def stream_processing():
    # Process data as it arrives
    stream_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "transactions") \
        .load()
    
    # Windowed aggregations
    windowed_result = stream_df \
        .withWatermark("timestamp", "10 minutes") \
        .groupBy(
            window(col("timestamp"), "5 minutes"),
            col("category")
        ) \
        .agg({"amount": "sum"})
    
    # Continuous writing
    query = windowed_result \
        .writeStream \
        .outputMode("update") \
        .format("console") \
        .start()
    
    query.awaitTermination()

# Key Differences:
# 1. Batch: Finite data, Stream: Infinite data
# 2. Batch: One-time processing, Stream: Continuous processing
# 3. Batch: High latency, Stream: Low latency
# 4. Batch: Simpler, Stream: More complex (state management, watermarks)
```

### Q40. How would you secure sensitive data in a PySpark pipeline?

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sha2, when, lit
import os

spark = SparkSession.builder.appName("DataSecurity").getOrCreate()

# 1. Encrypt sensitive columns
def encrypt_sensitive_data(df, sensitive_columns):
    for column in sensitive_columns:
        df = df.withColumn(f"{column}_encrypted", 
                          sha2(col(column), 256))
        df = df.drop(column)
    return df

# 2. Mask PII data
def mask_pii_data(df):
    return df \
        .withColumn("email_masked", 
                   regexp_replace(col("email"), r'(.{2}).*(@.*)', '$1***$2')) \
        .withColumn("phone_masked", 
                   regexp_replace(col("phone"), r'(\d{3})\d{4}(\d{4})', '$1****$2'))

# 3. Use secure data sources
secure_df = spark.read \
    .format("jdbc") \
    .option("url", "jdbc:postgresql://secure-db:5432/company") \
    .option("dbtable", "secure_table") \
    .option("user", os.getenv("DB_USER")) \
    .option("password", os.getenv("DB_PASSWORD")) \
    .option("encrypt", "true") \
    .option("trustServerCertificate", "false") \
    .load()

# 4. Implement row-level security
def apply_row_level_security(df, user_role):
    if user_role == "admin":
        return df
    elif user_role == "manager":
        return df.filter(col("department") == lit("manager_dept"))
    else:
        return df.filter(col("user_id") == lit(current_user_id()))

# 5. Secure output
secure_output = df \
    .write \
    .format("parquet") \
    .mode("overwrite") \
    .option("encryption.key", os.getenv("ENCRYPTION_KEY")) \
    .save("secure_output")

# 6. Audit logging
def log_data_access(operation, user, table):
    log_entry = spark.createDataFrame([
        (current_timestamp(), operation, user, table)
    ], ["timestamp", "operation", "user", "table"])
    
    log_entry.write \
        .mode("append") \
        .format("parquet") \
        .save("audit_logs")
```

## Advanced PySpark Features

### Q41. How do you handle large datasets in PySpark to optimize performance and reduce memory usage?

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, broadcast

spark = SparkSession.builder.appName("LargeDatasetOptimization").getOrCreate()

# 1. Optimize memory settings
spark.conf.set("spark.executor.memory", "8g")
spark.conf.set("spark.driver.memory", "4g")
spark.conf.set("spark.memory.fraction", "0.8")
spark.conf.set("spark.memory.storageFraction", "0.5")

# 2. Use appropriate file formats
# Parquet with compression
df.write \
    .mode("overwrite") \
    .option("compression", "snappy") \
    .parquet("optimized_data")

# 3. Partition appropriately
df.repartition(200, col("date"), col("region")) \
  .write \
  .partitionBy("date", "region") \
  .parquet("partitioned_data")

# 4. Use column pruning
df.select(col("id"), col("name"), col("required_column"))

# 5. Filter early
df.filter(col("date") >= "2023-01-01") \
  .select("required_columns")

# 6. Use broadcast joins
small_df = spark.read.parquet("small_lookup")
large_df = spark.read.parquet("large_fact")

result = large_df.join(broadcast(small_df), "join_key")

# 7. Cache strategically
cached_df = df.persist()
try:
    # Multiple operations
    result1 = cached_df.groupBy("category").count()
    result2 = cached_df.filter("value > 100")
finally:
    cached_df.unpersist()

# 8. Use adaptive query execution
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128MB")

# 9. Process in batches for very large datasets
def process_in_batches(df, batch_size=1000000):
    total_count = df.count()
    processed = 0
    
    results = []
    while processed < total_count:
        batch = df.limit(batch_size).offset(processed)
        processed_batch = process_batch(batch)
        results.append(processed_batch)
        processed += batch_size
    
    from functools import reduce
    from pyspark.sql import DataFrame
    return reduce(DataFrame.union, results)
```

### Q42. What is the purpose of Delta Lake, and how does it improve reliability?

```python
from pyspark.sql import SparkSession
from delta.tables import DeltaTable

spark = SparkSession.builder \
    .appName("DeltaLakeExample") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# 1. Create Delta Lake table
data = [(1, "Alice", 75000), (2, "Bob", 65000)]
df = spark.createDataFrame(data, ["id", "name", "salary"])

df.write.format("delta").mode("overwrite").save("delta_employees")

# 2. ACID transactions - Atomic operations
delta_table = DeltaTable.forPath(spark, "delta_employees")

# Upsert operation (merge)
new_data = spark.createDataFrame([(1, "Alice", 80000), (3, "Charlie", 70000)], ["id", "name", "salary"])

delta_table.alias("target").merge(
    new_data.alias("source"),
    "target.id = source.id"
).whenMatchedUpdate(set={"salary": "source.salary"}) \
 .whenNotMatchedInsert(values={"id": "source.id", "name": "source.name", "salary": "source.salary"}) \
 .execute()

# 3. Schema evolution
# Add new column without breaking existing data
df_with_new_column = df.withColumn("department", lit("Engineering"))
df_with_new_column.write \
    .format("delta") \
    .mode("overwrite") \
    .option("mergeSchema", "true") \
    .save("delta_employees")

# 4. Time travel - Query historical data
# Read version 1
history_v1 = spark.read.format("delta").option("versionAsOf", 1).load("delta_employees")

# Read from specific timestamp
history_timestamp = spark.read.format("delta") \
    .option("timestampAsOf", "2023-01-01T00:00:00Z") \
    .load("delta_employees")

# 5. Vacuum old files
delta_table.vacuum()  # Remove files older than 7 days

# 6. Optimize table performance
delta_table.optimize().executeCompaction()
delta_table.optimize().executeZOrderBy("salary")

# 7. Change data feed
# Read only changes
changes_df = spark.read.format("delta") \
    .option("readChangeFeed", "true") \
    .option("startingVersion", 2) \
    .load("delta_employees")
```

### Q43. How do you enable time travel queries using Delta Lake?

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("TimeTravel").getOrCreate()

# 1. Query by version
def read_version(version):
    return spark.read.format("delta") \
        .option("versionAsOf", version) \
        .load("delta_table")

# Read version 2
df_v2 = read_version(2)

# 2. Query by timestamp
def read_timestamp(timestamp):
    return spark.read.format("delta") \
        .option("timestampAsOf", timestamp) \
        .load("delta_table")

# Read from specific timestamp
df_timestamp = read_timestamp("2023-06-15T10:00:00Z")

# 3. Get table history
delta_table = DeltaTable.forPath(spark, "delta_table")
history = delta_table.history().select("version", "timestamp", "operation").show()

# 4. Restore to previous version
delta_table.restoreToVersion(5)  # Restore to version 5
delta_table.restoreToTimestamp("2023-06-15T10:00:00Z")  # Restore to timestamp

# 5. Compare versions
current_df = spark.read.format("delta").load("delta_table")
previous_df = spark.read.format("delta").option("versionAsOf", 3).load("delta_table")

# Find differences
from pyspark.sql.functions import col
changes = current_df.alias("current") \
    .join(previous_df.alias("previous"), "id", "outer") \
    .select(
        col("id"),
        when(col("current.value") != col("previous.value"), 
             concat(lit("Changed from "), col("previous.value"), 
                   lit(" to "), col("current.value"))).alias("change")
    )
```

### Q44. How do you handle complex aggregations using window functions?

```python
from pyspark.sql import SparkSession
from pyspark.sql import Window
from pyspark.sql.functions import col, row_number, rank, dense_rank, lag, lead
from pyspark.sql.functions import sum as _sum, avg, max, min, count, first, last

spark = SparkSession.builder.appName("ComplexAggregations").getOrCreate()

# Sample data
data = [
    ("Alice", "Sales", 5000, "2023-01-01"),
    ("Bob", "Sales", 6000, "2023-01-02"),
    ("Charlie", "Engineering", 7000, "2023-01-01"),
    ("Alice", "Sales", 5500, "2023-01-03"),
    ("Bob", "Sales", 6500, "2023-01-04"),
    ("Charlie", "Engineering", 7500, "2023-01-05")
]
df = spark.createDataFrame(data, ["name", "department", "salary", "date"])

# 1. Multiple window specifications
window_dept = Window.partitionBy("department").orderBy(col("salary").desc())
window_all = Window.orderBy(col("salary").desc())
window_date = Window.partitionBy("name").orderBy("date").rowsBetween(Window.unboundedPreceding, 0)

# 2. Complex ranking with ties
result = df.withColumn("dept_rank", rank().over(window_dept)) \
    .withColumn("overall_rank", dense_rank().over(window_all)) \
    .withColumn("pct_in_dept", (col("salary") / max("salary").over(window_dept) * 100)) \
    .withColumn("salary_diff_from_avg", col("salary") - avg("salary").over(window_dept))

# 3. Rolling aggregations
rolling_result = df.withColumn("running_total", _sum("salary").over(window_date)) \
    .withColumn("rolling_avg", avg("salary").over(window_date.rowsBetween(-2, 0))) \
    .withColumn("prev_salary", lag("salary", 1).over(window_date)) \
    .withColumn("salary_change", col("salary") - lag("salary", 1).over(window_date))

# 4. Percentile calculations
percentile_window = Window.partitionBy("department")
percentile_result = df.withColumn("dept_percentile", 
    (row_number().over(Window.partitionBy("department").orderBy("salary")) - 1) * 100.0 / 
    (count("*").over(percentile_window) - 1))

# 5. Complex conditional aggregations
from pyspark.sql.functions import when, sum as _sum
conditional_window = Window.partitionBy("department")

conditional_result = df.withColumn("high_salary_count", 
    sum(when(col("salary") > 6000, 1).otherwise(0)).over(conditional_window)) \
    .withColumn("salary_range", max("salary").over(conditional_window) - min("salary").over(conditional_window))

# 6. Multiple aggregations in single window
multi_agg_window = Window.partitionBy("department")
multi_agg_result = df.withColumn("dept_stats", 
    struct(
        avg("salary").over(multi_agg_window).alias("avg_salary"),
        max("salary").over(multi_agg_window).alias("max_salary"),
        min("salary").over(multi_agg_window).alias("min_salary"),
        count("*").over(multi_agg_window).alias("employee_count")
    ))
```

### Q45. What are stateful operations in Spark Structured Streaming?

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, window, count, sum as _sum, lag
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

spark = SparkSession.builder.appName("StatefulStreaming").getOrCreate()

# Define schema for streaming data
schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("timestamp", TimestampType(), True)
])

# 1. Read streaming data
streaming_df = spark.readStream \
    .schema(schema) \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "events") \
    .load() \
    .selectExpr("CAST(value AS STRING) as json") \
    .select(from_json(col("json"), schema).alias("data")) \
    .select("data.*")

# 2. Windowed aggregations (stateful)
windowed_counts = streaming_df \
    .withWatermark("timestamp", "10 minutes") \
    .groupBy(
        window(col("timestamp"), "5 minutes", "1 minute"),
        col("event_type")
    ) \
    .agg(
        count("*").alias("event_count"),
        _sum("amount").alias("total_amount")
    )

# 3. Session windows (variable-length windows based on activity)
session_windowed = streaming_df \
    .withWatermark("timestamp", "30 minutes") \
    .groupBy(
        col("user_id"),
        session_window(col("timestamp"), "10 minutes")
    ) \
    .agg(
        count("*").alias("session_events"),
        _sum("amount").alias("session_amount")
    )

# 4. Stateful mapGroupsWithState
from pyspark.sql.streaming import GroupState, GroupStateTimeout

def updateUserState(user_id, events, state: GroupState):
    if state.isTimedOut:
        state.remove()
        return []
    
    current_state = state.getOption() or {"total_events": 0, "total_amount": 0.0}
    
    # Update state with new events
    for event in events:
        current_state["total_events"] += 1
        current_state["total_amount"] += event.amount
    
    state.update(current_state)
    state.setTimeoutDuration("5 minutes")
    
    return [(user_id, current_state["total_events"], current_state["total_amount"])]

# Apply stateful transformation
stateful_result = streaming_df \
    .withWatermark("timestamp", "10 minutes") \
    .groupByKey(lambda row: row.user_id) \
    .flatMapGroupsWithState(updateUserState, 
                           outputMode="update",
                           timeoutConf=GroupStateTimeout.ProcessingTimeTimeout())

# 5. Write stateful stream
query = windowed_counts \
    .writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="1 minute") \
    .start()

# 6. Checkpointing for state recovery
query_with_checkpoint = session_windowed \
    .writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "checkpoint/stateful_stream") \
    .trigger(processingTime="30 seconds") \
    .start("delta_sessions")

query.awaitTermination()
```

### Q46. How do you implement error handling and retries in PySpark jobs?

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import time
import logging
from functools import wraps

spark = SparkSession.builder.appName("ErrorHandling").getOrCreate()

# 1. Retry decorator
def retry(max_retries=3, delay=1, backoff=2):
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            retries = 0
            while retries < max_retries:
                try:
                    return func(*args, **kwargs)
                except Exception as e:
                    retries += 1
                    if retries == max_retries:
                        logging.error(f"Failed after {max_retries} retries: {e}")
                        raise
                    wait_time = delay * (backoff ** (retries - 1))
                    logging.warning(f"Retry {retries}/{max_retries} after {wait_time}s: {e}")
                    time.sleep(wait_time)
        return wrapper
    return decorator

# 2. Error handling in data processing
def safe_process_data(df):
    try:
        # Validate input
        if df.count() == 0:
            raise ValueError("Empty DataFrame")
        
        # Process with error handling
        processed_df = df.withColumn("processed_value", 
                                   when(col("value").isNull(), 0).otherwise(col("value")))
        
        # Validate output
        null_count = processed_df.filter(col("processed_value").isNull()).count()
        if null_count > 0:
            logging.warning(f"Found {null_count} null values in output")
        
        return processed_df
    
    except Exception as e:
        logging.error(f"Error processing data: {e}")
        # Write error log
        error_df = spark.createDataFrame([(str(e), current_timestamp())], ["error", "timestamp"])
        error_df.write.mode("append").parquet("error_logs")
        raise

# 3. Try-catch with fallback
@retry(max_retries=3)
def read_with_retry(path):
    try:
        return spark.read.parquet(path)
    except Exception as e:
        logging.error(f"Failed to read {path}: {e}")
        # Try alternative format
        try:
            return spark.read.csv(path.replace(".parquet", ".csv"), header=True, inferSchema=True)
        except Exception as e2:
            logging.error(f"Fallback also failed: {e2}")
            raise

# 4. Circuit breaker pattern
class CircuitBreaker:
    def __init__(self, failure_threshold=5, timeout=60):
        self.failure_threshold = failure_threshold
        self.timeout = timeout
        self.failure_count = 0
        self.last_failure_time = None
        self.state = "CLOSED"  # CLOSED, OPEN, HALF_OPEN
    
    def call(self, func, *args, **kwargs):
        if self.state == "OPEN":
            if time.time() - self.last_failure_time > self.timeout:
                self.state = "HALF_OPEN"
            else:
                raise Exception("Circuit breaker is OPEN")
        
        try:
            result = func(*args, **kwargs)
            if self.state == "HALF_OPEN":
                self.state = "CLOSED"
                self.failure_count = 0
            return result
        except Exception as e:
            self.failure_count += 1
            self.last_failure_time = time.time()
            
            if self.failure_count >= self.failure_threshold:
                self.state = "OPEN"
            
            raise

# 5. Data validation with error handling
def validate_and_clean(df, rules):
    errors = []
    
    for column, rule in rules.items():
        try:
            if rule == "not_null":
                null_count = df.filter(col(column).isNull()).count()
                if null_count > 0:
                    errors.append(f"Column {column} has {null_count} null values")
                    df = df.filter(col(column).isNotNull())
            
            elif rule == "positive":
                negative_count = df.filter(col(column) < 0).count()
                if negative_count > 0:
                    errors.append(f"Column {column} has {negative_count} negative values")
                    df = df.filter(col(column) >= 0)
        
        except Exception as e:
            errors.append(f"Error validating {column}: {e}")
    
    # Log errors
    if errors:
        error_df = spark.createDataFrame([(error, current_timestamp()) for error in errors], 
                                       ["error", "timestamp"])
        error_df.write.mode("append").parquet("validation_errors")
    
    return df, errors

# 6. Job monitoring and alerting
def monitor_job(job_name, func):
    start_time = time.time()
    
    try:
        result = func()
        duration = time.time() - start_time
        
        # Log success
        success_log = spark.createDataFrame([
            (job_name, "SUCCESS", duration, current_timestamp())
        ], ["job_name", "status", "duration", "timestamp"])
        
        success_log.write.mode("append").parquet("job_logs")
        return result
    
    except Exception as e:
        duration = time.time() - start_time
        
        # Log failure
        failure_log = spark.createDataFrame([
            (job_name, "FAILURE", str(e), duration, current_timestamp())
        ], ["job_name", "status", "error", "duration", "timestamp"])
        
        failure_log.write.mode("append").parquet("job_logs")
        
        # Send alert (placeholder)
        send_alert(f"Job {job_name} failed: {e}")
        raise

def send_alert(message):
    # Implement alerting logic (email, Slack, etc.)
    logging.error(f"ALERT: {message}")
```

### Q47. How do you monitor and manage Spark clusters using Spark UI?

```python
from pyspark.sql import SparkSession
import requests
import json

spark = SparkSession.builder.appName("Monitoring").getOrCreate()

# 1. Enable monitoring configurations
spark.conf.set("spark.ui.enabled", "true")
spark.conf.set("spark.ui.port", "4040")
spark.conf.set("spark.ui.killEnabled", "true")
spark.conf.set("spark.eventLog.enabled", "true")
spark.conf.set("spark.eventLog.dir", "event_logs")

# 2. Get application information
def get_app_info():
    app_id = spark.sparkContext.applicationId
    return {
        "app_id": app_id,
        "ui_url": f"http://localhost:4040",
        "app_name": spark.sparkContext.appName,
        "driver_memory": spark.conf.get("spark.driver.memory"),
        "executor_memory": spark.conf.get("spark.executor.memory")
    }

# 3. Monitor job progress
def monitor_jobs():
    # Get active jobs from Spark UI REST API
    try:
        response = requests.get("http://localhost:4040/api/v1/applications")
        if response.status_code == 200:
            apps = response.json()
            for app in apps:
                print(f"Application: {app['name']} (ID: {app['id']})")
                
                # Get jobs for this application
                jobs_response = requests.get(f"http://localhost:4040/api/v1/applications/{app['id']}/jobs")
                if jobs_response.status_code == 200:
                    jobs = jobs_response.json()
                    for job in jobs:
                        print(f"  Job {job['jobId']}: {job['name']} - {job['status']}")
    except Exception as e:
        print(f"Error monitoring jobs: {e}")

# 4. Custom metrics collection
def collect_metrics():
    # Get executor information
    executors = spark.sparkContext.statusTracker().getExecutorInfos()
    
    metrics = {
        "active_executors": len([e for e in executors if e.isActive()]),
        "total_cores": sum(e.numCores() for e in executors if e.isActive()),
        "active_tasks": spark.sparkContext.statusTracker().getActiveJobsIds(),
        "completed_tasks": spark.sparkContext.statusTracker().getCompletedJobsIds()
    }
    
    return metrics

# 5. Performance tuning based on UI insights
def optimize_based_on_ui():
    # Check if there are many small tasks
    metrics = collect_metrics()
    
    if metrics["active_executors"] < 4:
        print("Consider increasing executor count")
    
    # Monitor GC time
    spark.conf.set("spark.executor.extraJavaOptions", "-XX:+PrintGCDetails -XX:+PrintGCTimeStamps")
    
    # Enable dynamic allocation
    spark.conf.set("spark.dynamicAllocation.enabled", "true")
    spark.conf.set("spark.dynamicAllocation.minExecutors", "2")
    spark.conf.set("spark.dynamicAllocation.maxExecutors", "10")

# 6. Alert on performance issues
def check_performance_issues():
    # Get stage information
    stages = spark.sparkContext.statusTracker().getStageInfo()
    
    issues = []
    for stage in stages:
        if stage.numTasks() > 1000 and stage.numCompletedTasks() / stage.numTasks() < 0.5:
            issues.append(f"Stage {stage.stageId} has many tasks and low completion rate")
        
        if stage.taskMetrics.shuffleReadMetrics and stage.taskMetrics.shuffleReadMetrics.totalBytesRead > 1000000000:  # 1GB
            issues.append(f"Stage {stage.stageId} has high shuffle read")
    
    if issues:
        for issue in issues:
            print(f"PERFORMANCE WARNING: {issue}")

# 7. Resource monitoring
def monitor_resources():
    # Get memory usage
    runtime = spark._jvm.org.apache.spark.SparkEnv.get().runtimeEnv()
    memory_usage = {
        "used_memory": runtime.memoryUsed(),
        "max_memory": runtime.maxMemory(),
        "memory_fraction": runtime.memoryUsed() / runtime.maxMemory()
    }
    
    print(f"Memory usage: {memory_usage['memory_fraction']:.2%}")
    
    if memory_usage['memory_fraction'] > 0.8:
        print("WARNING: High memory usage detected")
    
    return memory_usage
```

### Q48. What is the difference between SparkSession and SparkContext?

```python
from pyspark.sql import SparkSession
from pyspark import SparkContext

# SparkContext (Legacy)
# - Entry point for RDD operations
# - Low-level API
# - Manages cluster connection
# - No SQL capabilities

# SparkSession (Modern)
# - Unified entry point for all Spark functionality
# - High-level API (DataFrame, SQL, Streaming)
# - Includes SparkContext internally
# - Provides configuration management

# Creating SparkSession (recommended approach)
spark = SparkSession.builder \
    .appName("ModernSpark") \
    .master("local[*]") \
    .config("spark.sql.adaptive.enabled", "true") \
    .getOrCreate()

# Access underlying SparkContext
sc = spark.sparkContext

# Using SparkSession for DataFrame operations
df = spark.createDataFrame([(1, "Alice"), (2, "Bob")], ["id", "name"])

# Using SparkContext for RDD operations
rdd = sc.parallelize([1, 2, 3, 4, 5])

# Key Differences:
# 1. SparkSession includes SparkContext
# 2. SparkSession provides DataFrame/SQL APIs
# 3. SparkSession handles configuration better
# 4. SparkSession supports catalog operations
# 5. SparkSession is the recommended entry point

# Migration from SparkContext to SparkSession
# Old way:
# sc = SparkContext("local", "MyApp")
# sqlContext = SQLContext(sc)

# New way:
# spark = SparkSession.builder.appName("MyApp").getOrCreate()
# sc = spark.sparkContext (if needed)
```

### Q49. How do you handle late-arriving data in Spark Structured Streaming?

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, window, count, sum as _sum

spark = SparkSession.builder.appName("LateData").getOrCreate()

# 1. Configure watermark for handling late data
streaming_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "events") \
    .load() \
    .selectExpr("CAST(value AS STRING) as json") \
    .select(from_json(col("json"), event_schema).alias("data")) \
    .select("data.*")

# 2. Watermark configuration
# Allows late data up to 10 minutes after event time
watermarked_df = streaming_df \
    .withWatermark("event_time", "10 minutes")

# 3. Windowed aggregation with late data handling
windowed_counts = watermarked_df \
    .groupBy(
        window(col("event_time"), "5 minutes", "1 minute"),
        col("event_type")
    ) \
    .agg(
        count("*").alias("event_count"),
        _sum("amount").alias("total_amount")
    )

# 4. Output modes for late data
# Complete mode: Updates entire result table
complete_query = windowed_counts \
    .writeStream \
    .outputMode("complete") \
    .format("console") \
    .start()

# Update mode: Updates only changed rows
update_query = windowed_counts \
    .writeStream \
    .outputMode("update") \
    .format("console") \
    .start()

# 5. Custom late data handling
def process_with_late_handling(df):
    # Add processing time
    df_with_processing = df.withColumn("processing_time", current_timestamp())
    
    # Calculate delay
    df_with_delay = df_with_processing.withColumn("delay_minutes", 
        (col("processing_time").cast("long") - col("event_time").cast("long")) / 60)
    
    # Flag late data
    df_flagged = df_with_delay.withColumn("is_late", col("delay_minutes") > 10)
    
    return df_flagged

# 6. Multiple watermarks for different streams
# Stream 1: Events with 5-minute watermark
events_stream = spark.readStream \
    .format("kafka") \
    .option("subscribe", "events") \
    .load() \
    .selectExpr("CAST(value AS STRING) as json") \
    .select(from_json(col("json"), event_schema).alias("data")) \
    .select("data.*") \
    .withWatermark("event_time", "5 minutes")

# Stream 2: Reference data with 1-hour watermark
reference_stream = spark.readStream \
    .format("kafka") \
    .option("subscribe", "reference") \
    .load() \
    .selectExpr("CAST(value AS STRING) as json") \
    .select(from_json(col("json"), ref_schema).alias("data")) \
    .select("data.*") \
    .withWatermark("ref_time", "1 hour")

# Join streams with different watermarks
joined_stream = events_stream.join(
    reference_stream,
    events_stream.event_id == reference_stream.ref_id,
    "leftOuter"
)

# 7. Monitoring late data
def monitor_late_data(df):
    # Track late data statistics
    late_stats = df.filter(col("is_late") == True) \
        .groupBy(window(col("processing_time"), "1 hour")) \
        .agg(
            count("*").alias("late_count"),
            avg("delay_minutes").alias("avg_delay")
        )
    
    # Alert on high late data rate
    late_stats.writeStream \
        .outputMode("update") \
        .foreachBatch(lambda batch_df, batch_id: check_late_rate(batch_df)) \
        .start()

def check_late_rate(batch_df):
    for row in batch_df.collect():
        if row.late_count > 100:  # Threshold
            send_alert(f"High late data rate: {row.late_count} events in last hour")

# 8. Handling out-of-order data
# Configure to allow some disorder
spark.conf.set("spark.sql.streaming.allowMultipleWatermarks", "true")
spark.conf.set("spark.sql.streaming.stateStore.providerClass", "rocksdb")

# 9. State management for late data
# Use longer state retention for debugging
streaming_df \
    .withWatermark("event_time", "10 minutes") \
    .groupBy("event_id") \
    .agg(count("*").alias("occurrences")) \
    .writeStream \
    .outputMode("update") \
    .option("checkpointLocation", "checkpoint/late_data") \
    .start()
```

### Q50. What is the difference between Spark's Catalyst Optimizer and Tungsten Execution Engine?

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder.appName("Optimization").getOrCreate()

# Catalyst Optimizer (Logical Optimization)
# - Rule-based optimization
# - Query plan optimization
# - Predicate pushdown
# - Column pruning
# - Constant folding

# Example showing Catalyst optimization
df = spark.read.parquet("large_table")

# Catalyst will optimize this query:
result = df.filter(col("date") >= "2023-01-01") \
    .select(col("id"), col("name"), col("amount")) \
    .filter(col("amount") > 1000)

# Catalyst optimizations applied:
# 1. Predicate pushdown: Move filters closer to data source
# 2. Column pruning: Only read required columns
# 3. Filter reordering: Apply selective filters first
# 4. Constant folding: Pre-compute constant expressions

# View optimized plan
result.explain(extended=True)

# Tungsten Execution Engine (Physical Optimization)
# - Memory management
# - Binary processing
# - Code generation
# - Cache-friendly algorithms

# Enable Tungsten optimizations
spark.conf.set("spark.sql.codegen.wholeStage", "true")
spark.conf.set("spark.sql.inMemoryColumnarStorage.compressed", "true")
spark.conf.set("spark.sql.inMemoryColumnarStorage.batchSize", "10000")

# Example showing Tungsten benefits
# Tungsten generates optimized Java bytecode for expressions
optimized_df = df.withColumn("calculated", col("price") * col("quantity") * 1.1)

# Key Differences:

# Catalyst Optimizer:
# - Focuses on logical plan optimization
# - Applies transformation rules
# - Handles SQL and DataFrame operations
# - Works at the query planning level

# Tungsten Execution Engine:
# - Focuses on physical execution
# - Manages memory efficiently
# - Generates optimized bytecode
# - Works at the execution level

# Integration example:
# 1. Catalyst optimizes the logical plan
# 2. Tungsten executes the optimized physical plan

# Performance comparison
def compare_performance():
    import time
    
    # Without optimizations
    spark.conf.set("spark.sql.codegen.wholeStage", "false")
    start_time = time.time()
    result1 = df.groupBy("category").agg({"amount": "sum"}).collect()
    time_without_codegen = time.time() - start_time
    
    # With optimizations
    spark.conf.set("spark.sql.codegen.wholeStage", "true")
    start_time = time.time()
    result2 = df.groupBy("category").agg({"amount": "sum"}).collect()
    time_with_codegen = time.time() - start_time
    
    print(f"Without codegen: {time_without_codegen:.2f}s")
    print(f"With codegen: {time_with_codegen:.2f}s")
    print(f"Improvement: {(time_without_codegen - time_with_codegen) / time_without_codegen * 100:.1f}%")

# Monitoring optimization effects
def monitor_optimizations():
    # Check if Catalyst optimizations are applied
    df.explain()
    
    # Check if Tungsten codegen is used
    print(f"Whole-stage codegen enabled: {spark.conf.get('spark.sql.codegen.wholeStage')}")
    print(f"Tungsten memory management: {spark.conf.get('spark.memory.offHeap.enabled')}")
    
    # View query statistics
    spark.sql("SET spark.sql.codegen.wholeStage").show()
    spark.sql("SET spark.sql.inMemoryColumnarStorage.compressed").show()
```

## Bonus: Practical Coding Challenges

### 💻 Challenge 1: Write a PySpark function to remove duplicate rows from a DataFrame based on specific columns.

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window

def remove_duplicates_by_columns(df, duplicate_columns, keep="first"):
    """
    Remove duplicate rows based on specific columns.
    
    Args:
        df: Input DataFrame
        duplicate_columns: List of columns to check for duplicates
        keep: "first", "last", or "none" (remove all duplicates)
    
    Returns:
        DataFrame with duplicates removed
    """
    if keep == "none":
        # Remove all duplicate rows
        return df.dropDuplicates(duplicate_columns)
    
    else:
        # Keep first or last occurrence
        window_spec = Window.partitionBy(duplicate_columns).orderBy(col("id"))
        
        if keep == "first":
            df_with_row_num = df.withColumn("row_num", row_number().over(window_spec))
            return df_with_row_num.filter(col("row_num") == 1).drop("row_num")
        
        elif keep == "last":
            df_with_row_num = df.withColumn("row_num", row_number().over(window_spec.desc()))
            return df_with_row_num.filter(col("row_num") == 1).drop("row_num")

# Example usage
data = [
    (1, "Alice", "Sales", 5000),
    (2, "Bob", "Sales", 6000),
    (3, "Alice", "Sales", 5500),  # Duplicate name and department
    (4, "Charlie", "Engineering", 7000),
    (5, "Alice", "Marketing", 4500)  # Same name, different department
]
df = spark.createDataFrame(data, ["id", "name", "department", "salary"])

# Remove duplicates based on name and department, keep first occurrence
result = remove_duplicates_by_columns(df, ["name", "department"], keep="first")
result.show()
```

### 💻 Challenge 2: Create a PySpark pipeline to read a CSV file, filter out rows with null values, and write the result to a Parquet file.

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

def csv_to_parquet_pipeline(input_path, output_path, null_columns=None):
    """
    ETL pipeline: Read CSV -> Filter nulls -> Write Parquet
    
    Args:
        input_path: Path to input CSV file
        output_path: Path for output Parquet file
        null_columns: List of columns to check for nulls (if None, check all)
    """
    spark = SparkSession.builder.appName("CSVToParquetPipeline").getOrCreate()
    
    try:
        # Read CSV file with proper options
        df = spark.read \
            .option("header", "true") \
            .option("inferSchema", "true") \
            .option("nullValue", "") \
            .option("nanValue", "NaN") \
            .csv(input_path)
        
        print(f"Initial row count: {df.count()}")
        
        # Filter out rows with null values
        if null_columns is None:
            # Check all columns for nulls
            null_check = all(col(c).isNotNull() for c in df.columns)
        else:
            # Check specific columns for nulls
            null_check = all(col(c).isNotNull() for c in null_columns)
        
        filtered_df = df.filter(null_check)
        
        print(f"Row count after null filtering: {filtered_df.count()}")
        
        # Write to Parquet with partitioning and compression
        filtered_df.write \
            .mode("overwrite") \
            .option("compression", "snappy") \
            .partitionBy("department")  # Example partitioning
            .parquet(output_path)
        
        print(f"Data successfully written to {output_path}")
        
        return filtered_df
    
    except Exception as e:
        print(f"Error in pipeline: {e}")
        raise
    
    finally:
        spark.stop()

# Example usage
# csv_to_parquet_pipeline("input_data.csv", "output_data.parquet", ["name", "email", "salary"])
```

### 💻 Challenge 3: Implement a window function to rank salespeople based on total sales by region.

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, rank, dense_rank, row_number
from pyspark.sql.window import Window

def rank_salespeople_by_region(sales_df):
    """
    Rank salespeople based on total sales within each region.
    
    Returns DataFrame with multiple ranking methods.
    """
    # Calculate total sales per salesperson per region
    sales_by_person = sales_df.groupBy("region", "salesperson_id", "salesperson_name") \
        .agg(_sum("sales_amount").alias("total_sales"))
    
    # Define window specifications
    window_spec = Window.partitionBy("region").orderBy(col("total_sales").desc())
    
    # Apply different ranking functions
    ranked_sales = sales_by_person \
        .withColumn("rank", rank().over(window_spec)) \
        .withColumn("dense_rank", dense_rank().over(window_spec)) \
        .withColumn("row_num", row_number().over(window_spec)) \
        .withColumn("pct_of_region_sales", 
                   col("total_sales") / sum("total_sales").over(Window.partitionBy("region")) * 100)
    
    return ranked_sales

# Example usage
sales_data = [
    ("North", 1, "Alice", 10000),
    ("North", 2, "Bob", 15000),
    ("North", 1, "Alice", 12000),
    ("South", 3, "Charlie", 8000),
    ("South", 4, "Diana", 20000),
    ("South", 3, "Charlie", 7000),
    ("West", 5, "Eve", 18000),
    ("West", 6, "Frank", 9000)
]
sales_df = spark.createDataFrame(sales_data, ["region", "salesperson_id", "salesperson_name", "sales_amount"])

result = rank_salespeople_by_region(sales_df)
result.show()
```

### 💻 Challenge 4: Write a PySpark SQL query to calculate the average salary by department, including only employees with more than 3 years of experience.

```python
from pyspark.sql import SparkSession

def calculate_avg_salary_by_experience(input_path):
    """
    Calculate average salary by department for employees with >3 years experience.
    """
    spark = SparkSession.builder.appName("SalaryAnalysis").getOrCreate()
    
    # Read employee data
    employees_df = spark.read.parquet(input_path)
    
    # Create temporary view for SQL queries
    employees_df.createOrReplaceTempView("employees")
    
    # SQL query with experience filter and aggregation
    result_sql = spark.sql("""
        SELECT 
            department,
            COUNT(*) as employee_count,
            AVG(salary) as average_salary,
            MIN(salary) as min_salary,
            MAX(salary) as max_salary,
            STDDEV(salary) as salary_stddev,
            AVG(experience_years) as avg_experience
        FROM employees
        WHERE experience_years > 3
        GROUP BY department
        HAVING COUNT(*) >= 2  -- Only departments with at least 2 experienced employees
        ORDER BY average_salary DESC
    """)
    
    return result_sql

# Alternative DataFrame approach
def calculate_avg_salary_by_experience_df(input_path):
    """
    Same calculation using DataFrame API.
    """
    spark = SparkSession.builder.appName("SalaryAnalysis").getOrCreate()
    
    employees_df = spark.read.parquet(input_path)
    
    result_df = employees_df.filter(col("experience_years") > 3) \
        .groupBy("department") \
        .agg(
            count("*").alias("employee_count"),
            avg("salary").alias("average_salary"),
            min("salary").alias("min_salary"),
            max("salary").alias("max_salary"),
            stddev("salary").alias("salary_stddev"),
            avg("experience_years").alias("avg_experience")
        ) \
        .filter(col("employee_count") >= 2) \
        .orderBy(col("average_salary").desc())
    
    return result_df

# Example usage
# result = calculate_avg_salary_by_experience("employees.parquet")
# result.show()
```

### 💻 Challenge 5: Implement a PySpark function to split a large DataFrame into smaller DataFrames based on a specific column value.

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

def split_dataframe_by_column(df, split_column, output_path_prefix=None):
    """
    Split a DataFrame into smaller DataFrames based on column values.
    
    Args:
        df: Input DataFrame
        split_column: Column to split on
        output_path_prefix: If provided, save each split to separate files
    
    Returns:
        Dictionary of {column_value: DataFrame}
    """
    # Get unique values in the split column
    unique_values = [row[split_column] for row in df.select(split_column).distinct().collect()]
    
    split_dataframes = {}
    
    for value in unique_values:
        # Filter DataFrame for this value
        split_df = df.filter(col(split_column) == value)
        
        # Store in dictionary
        split_dataframes[value] = split_df
        
        # Optionally save to separate files
        if output_path_prefix:
            output_path = f"{output_path_prefix}_{value}"
            split_df.write.mode("overwrite").parquet(output_path)
            print(f"Saved {split_df.count()} rows for {split_column}={value} to {output_path}")
        
        print(f"Split {split_column}={value}: {split_df.count()} rows")
    
    return split_dataframes

# Advanced version with batch processing
def split_dataframe_with_batching(df, split_column, max_rows_per_split=1000000):
    """
    Split DataFrame into batches when single values have too many rows.
    """
    unique_values = [row[split_column] for row in df.select(split_column).distinct().collect()]
    split_dataframes = {}
    
    for value in unique_values:
        value_df = df.filter(col(split_column) == value)
        row_count = value_df.count()
        
        if row_count <= max_rows_per_split:
            split_dataframes[value] = value_df
        else:
            # Further split large groups into batches
            num_batches = (row_count // max_rows_per_split) + 1
            
            for i in range(num_batches):
                batch_df = value_df.limit(max_rows_per_split).offset(i * max_rows_per_split)
                if batch_df.count() > 0:
                    key = f"{value}_batch_{i+1}"
                    split_dataframes[key] = batch_df
                    print(f"Created batch {key} with {batch_df.count()} rows")
    
    return split_dataframes

# Example usage
data = [
    ("Alice", "Engineering", 75000),
    ("Bob", "Sales", 65000),
    ("Charlie", "Engineering", 80000),
    ("Diana", "Sales", 70000),
    ("Eve", "Marketing", 60000),
    ("Frank", "Engineering", 85000)
]
df = spark.createDataFrame(data, ["name", "department", "salary"])

# Split by department
splits = split_dataframe_by_column(df, "department", "output/split_by_dept")

# Access specific split
engineering_df = splits["Engineering"]
engineering_df.show()
```

---

# Quick Tips for Interviews

## Tip 1: Be ready to explain real-world scenarios where you've used PySpark.

When discussing PySpark experience, focus on:
- **Problem context**: Business challenges you solved
- **Technical approach**: Architecture and design decisions
- **Performance optimization**: How you improved efficiency
- **Business impact**: Results and metrics achieved

## Tip 2: Know how to optimize Spark jobs using caching, partitioning, and broadcasting.

Key optimization techniques:
- **Caching**: `df.cache()` or `df.persist()` for repeated operations
- **Partitioning**: `repartition()` and `coalesce()` for data distribution
- **Broadcasting**: `broadcast(small_df)` for join optimization
- **Configuration**: Adaptive query execution and memory settings

## Tip 3: Understand the trade-offs between RDDs, DataFrames, and Datasets.

| Feature | RDD | DataFrame | Dataset |
|---------|-----|-----------|---------|
| Type Safety | Compile-time | Runtime | Compile-time |
| Performance | Lower | Higher | Highest |
| Optimization | Manual | Catalyst | Catalyst |
| API | Functional | SQL/Functional | SQL/Functional |
| Use Case | Unstructured | Structured | Type-safe Structured |

---

*This comprehensive guide covers all 50 PySpark interview questions with detailed code examples and practical implementations. Use this as your reference for preparing for data engineering interviews focused on Apache Spark and PySpark.*
