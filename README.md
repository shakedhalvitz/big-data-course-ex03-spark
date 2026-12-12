# Big Data Course – Apache Spark on AWS EMR

**Students:** Shaked Halvitz & May Chen  
**Environment:** Amazon EMR (`emr-7.14.0`), Apache Spark `3.5.8`  
**Input Dataset:** 3 Project Gutenberg books (`1399-0.txt`, `2600-0.txt`, `5000-0.txt`)

---

## Exercise 1: Repartitioning (`repartition(5)`)

### Q1. Updated Code
Added `.repartition(5)` after `reduceByKey` to redistribute the dataset across 5 partitions before filtering and ordering:

```python
import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: wordcount <input_folder>", file=sys.stderr)
        sys.exit(-1)
    conf = SparkConf().setAppName("python-word-count")
    sc = SparkContext(conf=conf)
    text_file = sc.textFile("hdfs://" + sys.argv[1])
    counts = text_file.flatMap(lambda line: line.split(" ")) \
             .map(lambda word: (word, 1)) \
             .reduceByKey(lambda a, b: a + b) \
             .repartition(5) \
             .filter(lambda x: len(x[0]) > 5)
    # "takeOrdered" is an action.
    list = counts.takeOrdered(40, key=lambda x: -x[1])
    print("--------------------------------------------")
    print(*list, sep="\n")
    print("--------------------------------------------")
