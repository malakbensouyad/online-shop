FROM eclipse-temurin:17-jre
RUN useradd --system --uid 10001 --no-create-home app
WORKDIR /app
COPY target/order-service-1.0.0.jar app.jar
USER 10001
EXPOSE 9092
ENV PORT=9092
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "app.jar"]