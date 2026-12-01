FROM apache/hadoop:3.4.2 AS hadoop
FROM eclipse-temurin:11-jdk AS compile
COPY --from=hadoop /opt/hadoop/share/hadoop/common /common
COPY BatchLayout.java /src/
RUN mkdir /classes && javac --release 8 -cp '/common/*:/common/lib/*' -d /classes /src/BatchLayout.java && jar cf /batch.jar -C /classes .
FROM scratch
COPY --from=compile /batch.jar /
