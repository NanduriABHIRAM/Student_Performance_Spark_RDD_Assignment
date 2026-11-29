import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.rdd.RDD

/**
 * Student academic performance analysis using the original UCI Student Performance data.
 *
 * Important data integrity notes:
 * - The source contains no student name, department, semester, or Student ID columns.
 * - A generated record key (MAT-0001 / POR-0001) identifies a row in a subject file only.
 *   It is NOT an original student identifier and cannot link the same person across subjects.
 * - G3 is the final grade on a 0-20 scale. >75% is therefore G3 > 15.
 * - Department-wise counts cannot honestly be computed. We report school-wise counts
 *   (the source's real grouping field) and subject-wise counts instead.
 */
case class Student(
  recordId: String,
  subject: String,
  school: String,
  finalGrade: Int,
  firstPeriodGrade: Int,
  secondPeriodGrade: Int
)

object StudentPerformanceRDD {
  private def parseLine(line: String, subject: String, rowIndex: Long): Option[Student] = {
    // UCI files are semicolon-delimited; grade columns are the last three fields.
    val cols = line.split(";", -1).map(_.trim.stripPrefix("\"").stripSuffix("\""))
    if (cols.length < 33) None
    else {
      try {
        val g1 = cols(30).toInt
        val g2 = cols(31).toInt
        val g3 = cols(32).toInt
        Some(Student(f"$subject-$rowIndex%04d", subject, cols(0), g3, g1, g2))
      } catch {
        case _: NumberFormatException => None
      }
    }
  }

  private def loadSubject(sc: SparkContext, path: String, subject: String): RDD[Student] = {
    val lines = sc.textFile(path)
    val header = lines.first()
    lines.filter(_ != header)
      .zipWithIndex()
      .flatMap { case (line, idx) => parseLine(line, subject, idx + 1L) }
  }

  def main(args: Array[String]): Unit = {
    val base = if (args.nonEmpty) args(0) else "data/raw"
    val mathPath = s"$base/student-mat.csv"
    val portuguesePath = s"$base/student-por.csv"

    val conf = new SparkConf().setAppName("Student Academic Performance Analysis Using RDDs")
    val sc = new SparkContext(conf)
    sc.setLogLevel("WARN")

    try {
      val mathRDD = loadSubject(sc, mathPath, "MAT")
      val portugueseRDD = loadSubject(sc, portuguesePath, "POR")
      val students: RDD[Student] = mathRDD.union(portugueseRDD).cache()

      println("\\n========== DATASET SUMMARY ==========")
      println(s"Total course records: ${students.count()}")
      println(s"Mathematics records: ${mathRDD.count()}")
      println(s"Portuguese records: ${portugueseRDD.count()}")
      println("Note: course records are not guaranteed to be unique people across subjects.")

      println("\\n========== ALL STUDENT RECORDS (first 20) ==========")
      students.take(20).foreach(println)

      println("\\n========== STUDENTS ABOVE 75% ==========")
      val above75 = students.filter(s => s.finalGrade * 100.0 / 20.0 > 75.0)
      above75.take(50).foreach(s =>
        println(f"${s.recordId}%-10s ${s.subject}%-4s school=${s.school} grade=${s.finalGrade}/20 (${s.finalGrade*5}%.1f%%)")
      )
      println(s"Count scoring above 75%: ${above75.count()}")

      println("\\n========== COURSE-WISE COUNTS (closest valid equivalent to department-wise) ==========")
      students.map(s => (s.subject, 1)).reduceByKey(_ + _).collect().sortBy(_._1)
        .foreach { case (subject, count) => println(s"$subject -> $count course records") }

      println("\\n========== SCHOOL-WISE COUNTS ==========")
      students.map(s => (s.school, 1)).reduceByKey(_ + _).collect().sortBy(_._1)
        .foreach { case (school, count) => println(s"$school -> $count course records") }

      val gradeSumAndCount = students.map(s => (s.finalGrade.toLong, 1L))
        .reduce((a, b) => (a._1 + b._1, a._2 + b._2))
      val avg20 = gradeSumAndCount._1.toDouble / gradeSumAndCount._2
      println(f"\\nAverage final grade: $avg20%.3f / 20 (${avg20 * 5}%.2f%%)")

      val highest = students.reduce((a, b) => if (a.finalGrade >= b.finalGrade) a else b)
      println(s"Highest final grade record: $highest")

      println("\\n========== TRANSFORMATION vs ACTION ==========")
      val transformed = students.filter(_.finalGrade > 15).map(s => (s.subject, s.finalGrade))
      println("filter() and map() are transformations: no result has been computed yet.")
      println(s"count() is an action; it triggers execution. Result = ${transformed.count()}")

      println("\\n========== LAZY EVALUATION / DAG ==========")
      val dagRDD = students
        .filter(_.finalGrade > 15)
        .map(s => (s.school, s.finalGrade))
        .reduceByKey(_ + _)
      println("DAG lineage before action (toDebugString):")
      println(dagRDD.toDebugString)
      println("The following collect() action triggers the lineage:")
      dagRDD.collect().sortBy(_._1).foreach(println)

      println("\\n========== PARTITION INFORMATION ==========")
      println(s"Input RDD partitions: ${students.getNumPartitions}")
      println(s"Grouped RDD partitions: ${dagRDD.getNumPartitions}")
      println("Spark schedules partition tasks on executors; reduceByKey may shuffle data by key.")
      println("Inspect the Spark UI at http://localhost:4040 while the application is running.")
    } finally {
      sc.stop()
    }
  }
}
