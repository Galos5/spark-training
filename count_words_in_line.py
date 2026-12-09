import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: count_words_in_line <input_bucket>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("count_words_in_line")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("s3a://" + sys.argv[1])

    # (number of words in the line, the line itself)
    lines_with_counts = text_file.map(lambda line: (len(line.split()), line))

    # Keep the line with more words
    max_line = lines_with_counts.reduce(lambda a, b: a if a[0] >= b[0] else b)

    print("-------------------------------------------")
    print("Max words in a line:", max_line[0])
    print("Line:", max_line[1])
    print("-------------------------------------------")
