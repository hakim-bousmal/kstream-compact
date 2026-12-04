FROM eclipse-temurin:21-jre-jammy

# Define build arguments
ARG APP_NAME
ARG APP_VERSION

# Define run arguments
ENV APP_CONFIG_FILE undefined \
    LOG_CONFIG_FILE undefined \
    MAPPINGS_FILE undefined \
    JAVA_OPTS "-XX:+PrintFlagsFinal -XX:MaxRAMPercentage=80 -XX:InitialRAMPercentage=80" \
    EXPOSED_PORT 8080

# Copy project packaged jar
COPY ./target/$APP_NAME-$APP_VERSION-exec.jar app.jar

EXPOSE ${EXPOSED_PORT}

CMD echo "Run with \n APP_CONFIG_FILE: ${APP_CONFIG_FILE}, LOG_CONFIG_FILE: ${LOG_CONFIG_FILE} and MAPPINGS_FILE: ${MAPPINGS_FILE}" && \
    if [ "$MAPPINGS_FILE" = 'undefined' ] ; then \
    java -jar $JAVA_OPTS -Dlog4j2.configurationFile=file:$LOG_CONFIG_FILE app.jar --spring.config.location=file:$APP_CONFIG_FILE ; else \
    java -jar $JAVA_OPTS -Dlog4j2.configurationFile=file:$LOG_CONFIG_FILE app.jar --spring.config.location=file:$APP_CONFIG_FILE --spring.config.additional-location=file:$MAPPINGS_FILE ; fi
