FROM eclipse-temurin:17.0.18_8-jre-jammy AS java
FROM python:3.11.15-slim-bookworm AS python
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app TZ=UTC

FROM python AS producer
COPY requirements-base.txt requirements-test.txt ./
RUN pip install --no-cache-dir -r requirements-test.txt
COPY txintel txintel
COPY schemas schemas
COPY tests tests
COPY fixtures fixtures

FROM python AS spark
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk PATH=/opt/java/openjdk/bin:$PATH SPARK_LOCAL_IP=127.0.0.1
COPY requirements-base.txt requirements-spark.txt ./
RUN pip install --no-cache-dir -r requirements-spark.txt
COPY ops/prefetch.py ops/prefetch.py
RUN python ops/prefetch.py
COPY txintel txintel
COPY schemas schemas

FROM python AS dashboard
COPY requirements-dashboard.txt ./
RUN pip install --no-cache-dir -r requirements-dashboard.txt
COPY txintel txintel
COPY fixtures fixtures
COPY .streamlit .streamlit
CMD ["streamlit", "run", "txintel/dashboard.py", "--server.address=0.0.0.0", "--server.headless=true", "--browser.gatherUsageStats=false"]
