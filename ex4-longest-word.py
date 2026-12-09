import sys
from pyspark import SparkContext, SparkConf


def clean_word(word):
    # Drop commas / dots at the end of the word (e.g. "hello," -> "hello")
    return word.rstrip(".,")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: longest_word <input_bucket>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("python-longest-word")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("s3a://" + sys.argv[1])

    words = text_file.flatMap(lambda line: line.split()) \
                     .map(clean_word) \
                     .filter(lambda word: word.isalpha())   # only letters

    # reduce(): keep the longer of each pair of words
    longest = words.reduce(lambda a, b: a if len(a) >= len(b) else b)

    print("-------------------------------------------")
    print("Longest word:", longest)
    print("Length:", len(longest))
    print("-------------------------------------------")
