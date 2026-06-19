# Stage 1: Build the application
FROM maven:3.9-eclipse-temurin-21 AS build
COPY . /app
WORKDIR /app
RUN mvn clean package -DskipTests

# Stage 2: Run the application
FROM eclipse-temurin:21-jre
WORKDIR /app
# Copy the jar from the build stage
COPY --from=build /app/target/log-flow-analyzer-1.0-SNAPSHOT.jar app.jar

# Create directories for logs and database
RUN mkdir /logs && mkdir /db

# Run the application interactively
ENTRYPOINT ["java", "-Xms4g", "-Xmx8g", "-jar", "app.jar"]
