FROM python:3.11-slim-bookworm AS wheels
COPY requirements.txt /requirements.txt
RUN pip wheel --no-cache-dir --wheel-dir /wheels -r /requirements.txt
FROM python:3.11-slim-bookworm AS runtime
LABEL bigdata.lab="56"
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps tini bash && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 PYTHONUNBUFFERED=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
RUN --mount=type=bind,from=wheels,source=/wheels,target=/wheels pip install --no-cache-dir /wheels/*
RUN ln -s /usr/local/lib/python3.11/site-packages/pyspark /opt/spark && curl -fsSL https://raw.githubusercontent.com/apache/spark/v3.5.3/resource-managers/kubernetes/docker/src/main/dockerfiles/spark/entrypoint.sh -o /opt/entrypoint.sh && chmod +x /opt/entrypoint.sh
ENV SPARK_HOME=/opt/spark
WORKDIR /work
COPY app /opt/lab
COPY data /opt/data
COPY config.json /opt/config.json
ENV PYTHONPATH=/opt/lab
ENTRYPOINT ["/opt/entrypoint.sh"]
CMD ["python","/opt/lab/train.py"]
