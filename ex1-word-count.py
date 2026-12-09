import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: wordcount <input_folder>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("python-word-count-ex1")
    sc = SparkContext(conf=conf)

    # Exercise 1: repartition to 5 partitions -> the next stage runs 5 tasks
    text_file = sc.textFile("hdfs://" + sys.argv[1]).repartition(5)

    counts = text_file.flatMap(lambda line: line.split(" ")) \
                      .map(lambda word: (word, 1)) \
                      .reduceByKey(lambda a, b: a + b) \
                      .filter(lambda x: len(x[0]) > 5)

    list = counts.takeOrdered(40, key=lambda x: -x[1])
    print("-------------------------------------------")
    print(*list, sep="\n")
    print("-------------------------------------------")
