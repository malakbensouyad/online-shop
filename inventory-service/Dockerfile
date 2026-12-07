FROM eclipse-temurin:17-jre
RUN useradd --system --uid 10001 --no-create-home app
WORKDIR /app
COPY target/inventory-service-1.0.0.jar app.jar
USER 10001
EXPOSE 9091
ENV PORT=9091
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "app.jar"]