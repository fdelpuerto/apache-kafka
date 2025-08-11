# ===== Build stage =====
FROM gradle:8.9-jdk21 AS build
WORKDIR /workspace
COPY settings.gradle.kts build.gradle.kts ./
COPY common ./common
COPY live-app ./live-app
RUN --mount=type=cache,target=/home/gradle/.gradle     gradle :live-app:bootJar --no-daemon

# ===== Run stage =====
FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /workspace/live-app/build/libs/*.jar app.jar
ENV JAVA_OPTS=""
ENV KAFKA_BOOTSTRAP=kp-kafka:9092
EXPOSE 8081
ENTRYPOINT ["sh","-c","java $JAVA_OPTS -jar /app/app.jar"]
