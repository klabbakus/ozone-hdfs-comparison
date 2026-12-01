FROM apache/ozone:2.0.0 AS ozone
USER root
RUN set -eu; adapter=$(find /opt -name 'ozone-filesystem-hadoop3-*.jar' | head -1); test -n "$adapter"; cp "$adapter" /adapter.jar

FROM apache/hadoop:3.4.2 AS hadoop
FROM eclipse-temurin:11-jdk AS compile
COPY --from=hadoop /opt/hadoop/share/hadoop/common /common
COPY client/*.java /src/
RUN mkdir /classes && javac --release 8 -cp '/common/*:/common/lib/*' -d /classes /src/*.java && jar cf /bench.jar -C /classes .

FROM hadoop
USER root
COPY --from=ozone /adapter.jar /opt/hadoop/share/hadoop/common/lib/bench-ofs.jar
COPY --from=compile /bench.jar /opt/hadoop/share/hadoop/common/lib/
RUN set -eu; jarfile=$(find /opt/hadoop -name 'hadoop-mapreduce-client-jobclient-*-tests.jar' | head -1); test -s "$jarfile"; ln -s "$jarfile" /bench-tests.jar; mkdir -p /state; chown hadoop /state
USER hadoop
