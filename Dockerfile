# One image per service: docker build --build-arg MODULE=gateway-server .
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
COPY chat-common chat-common
COPY gateway-server gateway-server
COPY message-processor message-processor
COPY load-testing/custom-client load-testing/custom-client
# Tests need Docker, so they run in CI instead of here.
RUN mvn -q -B package -DskipTests -pl gateway-server,message-processor -am

FROM eclipse-temurin:21-jre
ARG MODULE
COPY --from=build /src/${MODULE}/target/${MODULE}-1.0-SNAPSHOT.jar /app.jar
USER nobody
ENTRYPOINT ["java", "-jar", "/app.jar"]
