FROM docker.elastic.co/logstash/logstash:8.11.0

USER root

# Install JDBC output plugin using built-in Logstash plugin manager
RUN bin/logstash-plugin install logstash-output-jdbc

# Expect PostgreSQL JDBC driver jar to be present in the build context
COPY postgresql-42.7.8.jar /usr/share/logstash/logstash-core/lib/jars/postgresql.jar

USER logstash

