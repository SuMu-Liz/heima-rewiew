FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
# 将 Maven 打包出的 jar 复制进镜像
COPY target/*.jar app.jar
EXPOSE 8081
ENTRYPOINT ["java", "-jar", "app.jar"]