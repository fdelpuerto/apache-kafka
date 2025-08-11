# ===== Build stage =====
FROM gradle:8.9-jdk21 AS build
WORKDIR /workspace
COPY settings.gradle.kts build.gradle.kts ./
COPY common ./common
COPY replay-app ./replay-app
RUN --mount=type=cache,target=/home/gradle/.gradle     gradle :replay-app:bootJar --no-daemon

# ===== Run stage =====
FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /workspace/replay-app/build/libs/*.jar app.jar
ENV JAVA_OPTS=""
ENV KAFKA_BOOTSTRAP=kp-kafka:9092
EXPOSE 8082
ENTRYPOINT ["sh","-c","java $JAVA_OPTS -jar /app/app.jar"]
