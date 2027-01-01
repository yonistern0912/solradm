ARG SOURCE=solr:9.10.0-slim
ARG TARGET=solr:10.1.0-slim
FROM ${SOURCE} AS source
FROM ${TARGET} AS target
FROM eclipse-temurin:21-jdk
COPY --from=source /opt/solr /opt/source
COPY --from=target /opt/solr /opt/target
WORKDIR /opt/migration
COPY common common
COPY compat compat
COPY reader reader
COPY writer writer
COPY compile worker ./
RUN ./compile && chmod 0755 worker && chmod -R a+rX build
USER 10001
ENTRYPOINT ["/opt/migration/worker"]
