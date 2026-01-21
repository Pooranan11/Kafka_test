from __future__ import print_function

import sys
from pyspark import SparkContext
from pyspark.streaming import StreamingContext


def main(host, port):
    # Création du SparkContext
    sc = SparkContext(appName="PythonStreamingNetworkWordCount")

    # Réduction du niveau de logs Spark
    sc.setLogLevel("ERROR")

    # StreamingContext avec micro-batch de 1 seconde
    ssc = StreamingContext(sc, 1)

    # Lecture du flux TCP
    lines = ssc.socketTextStream(host, int(port))

    # Word count
    counts = (
        lines
        .flatMap(lambda line: line.split(" "))
        .map(lambda word: (word.lower(), 1))
        .reduceByKey(lambda a, b: a + b)
    )

    # Affichage des résultats
    counts.pprint()

    # Démarrage du streaming
    ssc.start()
    ssc.awaitTermination()


if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: network_wordcount_clean.py <hostname> <port>", file=sys.stderr)
        sys.exit(1)

    host = sys.argv[1]
    port = sys.argv[2]

    main(host, port)