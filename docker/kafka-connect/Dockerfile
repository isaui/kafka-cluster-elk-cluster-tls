FROM confluentinc/cp-kafka-connect-base:7.5.0

USER root

# Create plugin directory
RUN mkdir -p /usr/share/java/kafka-connect-elasticsearch

# Download ALL dependencies from POM 15.0.0 (es.version=7.17.23, jackson=2.16.0)
RUN cd /usr/share/java/kafka-connect-elasticsearch && \
    # Main connector 15.0.0
    curl -L -O https://packages.confluent.io/maven/io/confluent/kafka-connect-elasticsearch/15.0.0/kafka-connect-elasticsearch-15.0.0.jar && \
    \
    # Elasticsearch 7.17.23 full stack
    curl -L -O https://repo1.maven.org/maven2/org/elasticsearch/client/elasticsearch-rest-high-level-client/7.17.23/elasticsearch-rest-high-level-client-7.17.23.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/elasticsearch/client/elasticsearch-rest-client/7.17.23/elasticsearch-rest-client-7.17.23.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/elasticsearch/elasticsearch/7.17.23/elasticsearch-7.17.23.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/elasticsearch/elasticsearch-x-content/7.17.23/elasticsearch-x-content-7.17.23.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/elasticsearch/elasticsearch-core/7.17.23/elasticsearch-core-7.17.23.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/elasticsearch/elasticsearch-secure-sm/7.17.23/elasticsearch-secure-sm-7.17.23.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/elasticsearch/elasticsearch-geo/7.17.23/elasticsearch-geo-7.17.23.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/elasticsearch/elasticsearch-lz4/7.17.23/elasticsearch-lz4-7.17.23.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/elasticsearch/plugin/lang-mustache-client/7.17.23/lang-mustache-client-7.17.23.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/elasticsearch/plugin/rank-eval-client/7.17.23/rank-eval-client-7.17.23.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/elasticsearch/plugin/parent-join-client/7.17.23/parent-join-client-7.17.23.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/elasticsearch/plugin/aggs-matrix-stats-client/7.17.23/aggs-matrix-stats-client-7.17.23.jar && \
    \
    # Apache HTTP Components
    curl -L -O https://repo1.maven.org/maven2/org/apache/httpcomponents/httpclient/4.5.13/httpclient-4.5.13.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/apache/httpcomponents/httpcore/4.4.13/httpcore-4.4.13.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/apache/httpcomponents/httpasyncclient/4.1.4/httpasyncclient-4.1.4.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/apache/httpcomponents/httpcore-nio/4.4.13/httpcore-nio-4.4.13.jar && \
    \
    # Lucene 8.11.3 (full set for ES 7.17.23)
    curl -L -O https://repo1.maven.org/maven2/org/apache/lucene/lucene-core/8.11.3/lucene-core-8.11.3.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/apache/lucene/lucene-analyzers-common/8.11.3/lucene-analyzers-common-8.11.3.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/apache/lucene/lucene-backward-codecs/8.11.3/lucene-backward-codecs-8.11.3.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/apache/lucene/lucene-grouping/8.11.3/lucene-grouping-8.11.3.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/apache/lucene/lucene-highlighter/8.11.3/lucene-highlighter-8.11.3.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/apache/lucene/lucene-join/8.11.3/lucene-join-8.11.3.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/apache/lucene/lucene-memory/8.11.3/lucene-memory-8.11.3.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/apache/lucene/lucene-misc/8.11.3/lucene-misc-8.11.3.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/apache/lucene/lucene-queries/8.11.3/lucene-queries-8.11.3.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/apache/lucene/lucene-queryparser/8.11.3/lucene-queryparser-8.11.3.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/apache/lucene/lucene-sandbox/8.11.3/lucene-sandbox-8.11.3.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/apache/lucene/lucene-spatial-extras/8.11.3/lucene-spatial-extras-8.11.3.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/apache/lucene/lucene-spatial3d/8.11.3/lucene-spatial3d-8.11.3.jar && \
    curl -L -O https://repo1.maven.org/maven2/org/apache/lucene/lucene-suggest/8.11.3/lucene-suggest-8.11.3.jar && \
    \
    # Jackson 2.16.0 (POM version)
    curl -L -O https://repo1.maven.org/maven2/com/fasterxml/jackson/core/jackson-core/2.16.0/jackson-core-2.16.0.jar && \
    curl -L -O https://repo1.maven.org/maven2/com/fasterxml/jackson/core/jackson-databind/2.16.0/jackson-databind-2.16.0.jar && \
    curl -L -O https://repo1.maven.org/maven2/com/fasterxml/jackson/core/jackson-annotations/2.16.0/jackson-annotations-2.16.0.jar && \
    curl -L -O https://repo1.maven.org/maven2/com/fasterxml/jackson/dataformat/jackson-dataformat-cbor/2.16.0/jackson-dataformat-cbor-2.16.0.jar && \
    curl -L -O https://repo1.maven.org/maven2/com/fasterxml/jackson/dataformat/jackson-dataformat-smile/2.16.0/jackson-dataformat-smile-2.16.0.jar && \
    curl -L -O https://repo1.maven.org/maven2/com/fasterxml/jackson/dataformat/jackson-dataformat-yaml/2.16.0/jackson-dataformat-yaml-2.16.0.jar && \
    \
    # Commons
    curl -L -O https://repo1.maven.org/maven2/commons-logging/commons-logging/1.2/commons-logging-1.2.jar && \
    curl -L -O https://repo1.maven.org/maven2/commons-codec/commons-codec/1.15/commons-codec-1.15.jar && \
    \
    # HdrHistogram, HPPC, T-Digest
    curl -L -O https://repo1.maven.org/maven2/org/hdrhistogram/HdrHistogram/2.1.9/HdrHistogram-2.1.9.jar && \
    curl -L -O https://repo1.maven.org/maven2/com/carrotsearch/hppc/0.8.1/hppc-0.8.1.jar && \
    curl -L -O https://repo1.maven.org/maven2/com/tdunning/t-digest/3.2/t-digest-3.2.jar && \
    \
    # Log4j 2.17.1
    curl -L -O https://repo1.maven.org/maven2/org/apache/logging/log4j/log4j-api/2.17.1/log4j-api-2.17.1.jar && \
    \
    # JOpt Simple
    curl -L -O https://repo1.maven.org/maven2/net/sf/jopt-simple/jopt-simple/5.0.4/jopt-simple-5.0.4.jar && \
    \
    # SnakeYAML
    curl -L -O https://repo1.maven.org/maven2/org/yaml/snakeyaml/2.2/snakeyaml-2.2.jar && \
    \
    # LZ4
    curl -L -O https://repo1.maven.org/maven2/org/lz4/lz4-java/1.8.0/lz4-java-1.8.0.jar

# Verify
RUN ls -la /usr/share/java/kafka-connect-elasticsearch/ && \
    echo "Total JARs:" && \
    ls -1 /usr/share/java/kafka-connect-elasticsearch/*.jar | wc -l

USER appuser
