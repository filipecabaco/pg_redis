# Spring Boot, Spring Data Redis (Lettuce) and Spring Session Data Redis, at the
# versions the Spring Boot BOM in pom.xml pins, built with Maven.
FROM maven:3.10.2-eclipse-temurin-25-noble AS build
WORKDIR /src
COPY pom.xml ./
RUN mvn -B -q dependency:go-offline
COPY src ./src
RUN mvn -B -q package -DskipTests

FROM eclipse-temurin:25.0.5.1_2-jre-noble
COPY --from=build /src/target/app.jar /app.jar
ENTRYPOINT ["java", "-jar", "/app.jar"]
