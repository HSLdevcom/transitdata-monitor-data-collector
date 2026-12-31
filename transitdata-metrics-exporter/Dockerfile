# syntax=docker/dockerfile:1
# check=error=true

FROM hsldevcom/infodevops-docker-base-images:1.1.1-25-java-jdk AS build
WORKDIR /usr/app

COPY mvnw pom.xml ./
COPY .mvn .mvn
COPY src src

RUN ./mvnw -B package -DskipTests

FROM hsldevcom/infodevops-docker-base-images:1.1.1-25-java-jre
RUN useradd --system --uid 10001 --no-create-home app
COPY --from=build /usr/app/target/transitdata-metrics-exporter.jar /usr/app/transitdata-metrics-exporter.jar
USER 10001
ENTRYPOINT ["java", "-XX:InitialRAMPercentage=70", "-XX:MaxRAMPercentage=70", "-jar", "/usr/app/transitdata-metrics-exporter.jar"]
