# Base locale avec Python 3.8 + pip (image Spark deja presente).
# Sur une machine vierge : FROM python:3.11-slim
FROM architecturededoonnees-spark-master:latest

USER root
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .

USER spark
ENTRYPOINT ["python3"]
