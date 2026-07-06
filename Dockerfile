FROM docker.1ms.run/eclipse-temurin:17-jre-alpine
WORKDIR /app
COPY target/cloud-disk-*.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
