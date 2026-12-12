# Big Data Course – EX03 - Spark training 

**Students:** 
Shaked Halvitz - 318675857 
May Chen - 322780511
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
```

### Q2. Spark History UI – Completed Stages (5/5 Tasks)
By default, Spark created 3 tasks (matching the 3 input files). Adding `.repartition(5)` triggered a shuffle stage (`coalesce`), resulting in **5/5 tasks** in the final `takeOrdered` stage:

![Exercise 1 - 5 Tasks in Spark UI](ex1.png)

---

## Exercise 2: Distinct Word Count & Caching (`.cache()`)

### Q1. Updated Code
Added `.cache()` immediately after `reduceByKey` (and prior to filtering words with length > 5) so that the aggregated word-count RDD is persisted in memory and reused without recomputing from HDFS for both `takeOrdered` and `all_counts.count()`:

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
    
    all_counts = text_file.flatMap(lambda line: line.split(" ")) \
                 .map(lambda word: (word, 1)) \
                 .reduceByKey(lambda a, b: a + b) \
                 .cache()
    
    counts = all_counts.filter(lambda x: len(x[0]) > 5)
    # "takeOrdered" is an action.
    list = counts.takeOrdered(40, key=lambda x: -x[1])
    print("--------------------------------------------")
    print(*list, sep="\n")
    print("--------------------------------------------")
    print("Total distinct words:", all_counts.count())
```

### Q2. Terminal Output (`Total distinct words: 77928`)
The second job (`count`) completed in `0.23s` by reading directly from the cached RDD in memory:

![Exercise 2 - Total Distinct Words](ex2.png)

---

## Exercise 3: Reading Input Directly from Amazon S3 (`s3a://`)

### Q1. DAG Visualization & Stages Reading from S3
Updated `sc.textFile("s3a://" + sys.argv[1])` and ran `spark-submit spark-word-count.py books-123456789/`:

![Exercise 3 - S3 DAG Visualization](ex3.png)

---

## Exercise 4: Finding the Longest Word using `reduce()`

### Q1. Updated Code
Stripped trailing commas and periods using `.rstrip(",.")`, filtered strictly alphabetic words using `.isalpha()` (excluding hyphenated words and punctuation), and applied `.reduce()` to find the longest word:

```python
import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: wordcount <input_folder>", file=sys.stderr)
        sys.exit(-1)
    conf = SparkConf().setAppName("python-longest-word")
    sc = SparkContext(conf=conf)
    text_file = sc.textFile("s3a://" + sys.argv[1])
    
    longest_word = text_file.flatMap(lambda line: line.split(" ")) \
                   .map(lambda word: word.rstrip(",.")) \
                   .filter(lambda word: word.isalpha()) \
                   .reduce(lambda a, b: a if len(a) >= len(b) else b)
                   
    print("--------------------------------------------")
    print("Longest word:", longest_word, "| Length:", len(longest_word))
    print("--------------------------------------------")
```

### Q2. Terminal Output (`straightforwardness`)

![Exercise 4 - Longest Word](ex4.png)

---

## Exercise 5: Finding the Line with the Most Words (`count_words_in_line.py`)

### Q1. Code (`count_words_in_line.py`)
Mapped each line to a `(word_count, line_text)` tuple using `len(line.split())` and used `.reduce()` to identify the line containing the maximum number of words:

```python
import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: count_words_in_line <input_folder>", file=sys.stderr)
        sys.exit(-1)
    conf = SparkConf().setAppName("count-words-in-line")
    sc = SparkContext(conf=conf)
    text_file = sc.textFile("s3a://" + sys.argv[1])
    
    max_line = text_file.map(lambda line: (len(line.split()), line)) \
               .reduce(lambda a, b: a if a[0] >= b[0] else b)
               
    print("--------------------------------------------")
    print("Max words in line:", max_line[0])
    print("Line content:", max_line[1])
    print("--------------------------------------------")
```

### Q2. Terminal Output (`Max words in line: 51`)

![Exercise 5 - Max Words in Line](ex5.png)
