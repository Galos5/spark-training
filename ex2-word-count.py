import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: wordcount <input_folder>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("python-word-count-ex2")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("hdfs://" + sys.argv[1])

    # All words with their counts (no length filter).
    # Cached because two actions use it: takeOrdered (via counts) and count().
    # Without cache, the second action would re-read the files from disk
    # and redo the shuffle.
    word_counts = text_file.flatMap(lambda line: line.split(" ")) \
                           .filter(lambda word: word != "") \
                           .map(lambda word: (word, 1)) \
                           .reduceByKey(lambda a, b: a + b) \
                           .cache()

    counts = word_counts.filter(lambda x: len(x[0]) > 5)

    list = counts.takeOrdered(40, key=lambda x: -x[1])
    print("-------------------------------------------")
    print(*list, sep="\n")
    print("-------------------------------------------")

    # Exercise 2a: number of distinct words (all words, any length)
    distinct_words = word_counts.count()
    print("Total distinct words found:", distinct_words)
    print("-------------------------------------------")
