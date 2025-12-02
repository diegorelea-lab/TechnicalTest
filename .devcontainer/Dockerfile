# Usamos Ubuntu como base
FROM ubuntu:22.04

# Evitar preguntas interactivas al instalar
ENV DEBIAN_FRONTEND=noninteractive

# Instalar utilidades necesarias + Maven
RUN apt update && apt install -y \
    curl \
    wget \
    nano \
    tar \
    git \
    openjdk-17-jdk \
    maven \
    && rm -rf /var/lib/apt/lists/*

# =====================================================
# INSTALAR SPARK 3.5.0 + HADOOP 3
# =====================================================

ENV SPARK_VERSION=3.5.0
ENV HADOOP_VERSION=3
ENV SPARK_HOME=/opt/spark

# Descargar y extraer Spark
RUN mkdir -p /opt/spark && \
    curl -L https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz \
        -o /tmp/spark.tgz && \
    tar -xzf /tmp/spark.tgz -C /opt/spark --strip-components=1 && \
    rm /tmp/spark.tgz

# Añadir Spark al PATH
ENV PATH="$SPARK_HOME/bin:$PATH"

# =====================================================
# CONFIG JAVA + SPARK
# =====================================================

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Verificaciones opcionales
RUN java -version
RUN mvn -version
RUN echo "Spark instalado en: $SPARK_HOME"

# Carpeta de trabajo
WORKDIR /workspaces/etl-spark-java
