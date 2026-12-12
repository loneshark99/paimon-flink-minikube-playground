FROM flink:1.20.3-scala_2.12-java17

COPY lib/paimon-flink-1.20-2.1.1.jar /opt/flink/lib/paimon-flink-1.20-2.1.1.jar
COPY lib/flink-shaded-hadoop-2-uber-2.8.3-10.0.jar /opt/flink/lib/flink-shaded-hadoop-2-uber-2.8.3-10.0.jar
COPY target/paimon-hello-world.jar /opt/flink/usrlib/paimon-hello-world.jar
COPY query-paimon.sql /opt/flink/usrlib/query-paimon.sql
