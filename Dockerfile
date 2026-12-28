FROM python:3.12-slim-trixie

# Java para PySpark; procps porque los scripts de Spark usan `ps`
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Copiamos primero solo el requirements para aprovechar la caché de Docker
COPY requirements-docker.txt .
RUN pip install --no-cache-dir -r requirements-docker.txt

# Usuario sin privilegios
RUN useradd --create-home --uid 1000 spark
USER spark

# Descarga los JAR de Delta al construir, para no depender de Maven al ejecutar
RUN python -c "from pyspark.sql import SparkSession; from delta import configure_spark_with_delta_pip as c; c(SparkSession.builder.master('local[1]')).getOrCreate().stop()"

# El código va al final: es lo que más cambia
COPY pipelines/ ./pipelines/

CMD ["python", "pipelines/bronze/ingest_freddie_mac.py"]
