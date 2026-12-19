# Build and test with Maven, so you do not need Maven or Java on your computer
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /app
COPY pom.xml .
RUN mvn -q -B dependency:go-offline
COPY src src
RUN mvn -B -ntp package

FROM eclipse-temurin:21-jre
COPY --from=build /app/target/medallion.jar /medallion.jar
ENTRYPOINT ["java", "-jar", "/medallion.jar"]
