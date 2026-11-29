# Student Academic Performance Analysis Using Apache Spark RDDs

## Dataset integrity (read this first)
This assignment uses the **original UCI Student Performance dataset** by Paulo Cortez and Alice Silva. The two original semicolon-separated files are:
- `student-mat.csv`: Mathematics course, 395 records
- `student-por.csv`: Portuguese course, 649 records

The source data has no `Student ID`, `Name`, `Department`, or `Semester` columns. We do not invent these fields. The code creates a transparent row key (`MAT-0001`, `POR-0001`) only to identify a record within its source file; it is not a real student ID. Some people may appear in both subject files, and the dataset does not provide a key to link them. Therefore the combined count is **course records**, not a count of unique individuals.

The real source has `school` (`GP` / `MS`) and subject (Math / Portuguese). Department-wise counts are not possible; this implementation reports subject-wise and school-wise counts instead.

Grades `G1`, `G2`, and `G3` are on a 0–20 scale. `G3` is the final grade. The assignment's “more than 75 marks” requirement is interpreted as **more than 75%**: `G3 / 20 * 100 > 75`, equivalent to `G3 > 15`. The boundary is strict: a grade of 15/20 is exactly 75%, so it is not included.

## 1. Requirements
- Java 8 or newer
- Scala 2.12
- Apache Spark 3.5.1
- Maven 3.6+
- Python 3 (only for downloading the dataset)

## 2. Download the real dataset
From the project root:

```bash
python3 scripts/download_dataset.py
```

The script first downloads the official UCI archive. If that fails, it downloads unchanged CSV copies from a public mirror that identifies the same UCI source. It verifies 395 and 649 data rows. No sample or synthetic rows are generated.

Official dataset: https://archive.ics.uci.edu/dataset/320/student+performance

## 3. Build
```bash
mvn clean package
```

## 4. Run locally with Spark
```bash
spark-submit --master 'local[*]' \
  --class StudentPerformanceRDD \
  target/student-performance-rdd-1.0.0.jar \
  data/raw
```

On Windows PowerShell, run the same `spark-submit` command on one line. If Spark is installed through a package manager, ensure `spark-submit` is on PATH.

## 5. Assignment tasks mapped to implementation
1. Scala application and `Student` entity: `StudentPerformanceRDD.scala`.
2. Multiple student objects and RDD: two source files are parsed to RDDs and combined with `union`.
3. RDD operations:
   - Display records: `take(20)`
   - Above 75%: `filter`
   - Department equivalent: subject-wise and school-wise `map` + `reduceByKey`
   - Average marks: `map` + `reduce`
   - Highest grade: `reduce`
4. Transformations vs actions: `filter` / `map` vs `count`, `take`, `collect`, `reduce`.
5. Lazy evaluation: construct a transformation chain, then trigger it with `count`.
6. DAG: `toDebugString` prints RDD lineage; `reduceByKey` introduces a shuffle boundary.
7. Cluster distribution: Spark divides input into partitions, schedules tasks on executors, and performs shuffle for keyed aggregation.

## 6. Understanding the DAG
Conceptual lineage:

```text
student-mat.csv -> textFile -> filter header -> zipWithIndex -> parse -> Math RDD
                                                                  \
                                                                   union -> cache -> filter(G3 > 15)
                                                                  /                         |
student-por.csv -> textFile -> filter header -> zipWithIndex -> parse -> Portuguese RDD    map(school, G3)
                                                                                             |
                                                                                         reduceByKey
                                                                                             |
                                                                                          collect()
```

`filter`, `map`, and `union` are narrow transformations in this pipeline (the union may read from both parents). `reduceByKey` requires values with the same key to be brought together and normally causes a shuffle. The actual physical plan depends on partitions and Spark runtime settings; inspect `toDebugString` and Spark UI rather than assuming a fixed number of tasks.

## 7. Transformations, actions, and lazy evaluation
- A transformation creates a new RDD lineage; it does not immediately compute the records.
- An action requests a result or writes output and causes Spark to execute the required lineage.
- Spark can combine transformations into stages. A shuffle-dependent operation such as `reduceByKey` separates stages.
- `cache()` marks the RDD for reuse; materialization happens when an action first evaluates it.

## 8. Cluster execution explanation
1. The driver creates the SparkContext and builds the RDD lineage.
2. Input files are split into partitions (typically according to Hadoop input split rules).
3. The scheduler creates tasks for partitions and sends them to available executors.
4. Each executor processes its assigned partition.
5. For `reduceByKey`, intermediate key/value pairs are shuffled so equal keys can be aggregated.
6. The final action returns results to the driver.
7. In local mode, tasks run on local worker threads; on a real cluster, executors run on worker machines.

## 9. Expected source row counts (not Spark run output)
- Math: 395 records
- Portuguese: 649 records
- Combined: 1,044 course records

Actual counts, average, top record and above-75% results are calculated by Spark at runtime from the downloaded files. They are intentionally not hard-coded into this report.

## 10. Dataset citation
Cortez, P. (2008). *Student Performance* [Dataset]. UCI Machine Learning Repository. https://doi.org/10.24432/C5TG7T

License: Creative Commons Attribution 4.0 International (CC BY 4.0). Cite the source and authors in submissions.
