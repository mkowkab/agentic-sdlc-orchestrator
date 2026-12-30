# syntax=docker/dockerfile:1

FROM maven:3.9-eclipse-temurin-26 AS builder
WORKDIR /workspace

COPY pom.xml .
RUN --mount=type=cache,target=/root/.m2 mvn -B dependency:go-offline

COPY src ./src
RUN --mount=type=cache,target=/root/.m2 mvn -B test package dependency:copy-dependencies \
    -DincludeScope=runtime \
    -DoutputDirectory=/workspace/target/libs

RUN mkdir -p /staging/libs && \
    cp /workspace/target/sdlc-url-shortener-orchestrator-*.jar /staging/app.jar && \
    cp /workspace/target/libs/*.jar /staging/libs/

FROM eclipse-temurin:26-jdk AS runtime
RUN groupadd --system orchestrator && useradd --system --gid orchestrator --home-dir /app --create-home orchestrator

WORKDIR /app
COPY --from=builder --chown=orchestrator:orchestrator /staging/app.jar /app/app.jar
COPY --from=builder --chown=orchestrator:orchestrator /staging/libs /app/libs

RUN mkdir -p /app/data/runs && chown -R orchestrator:orchestrator /app/data

USER orchestrator

ENV JAVA_OPTS="-XX:+UseContainerSupport -XX:MaxRAMPercentage=75.0"
ENV SCENARIO="GREENFIELD"
ENV RUNNER_ARGS=""

ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -cp '/app/app.jar:/app/libs/*' com.orchestrator.app.OrchestratorRunner --scenario \"$SCENARIO\" --data-dir /app/data/runs $RUNNER_ARGS"]
