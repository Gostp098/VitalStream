
FROM apache/spark:3.5.3-python3

USER root

RUN pip install --no-cache-dir \
    pymongo \
    pyyaml \
    pandas==2.0.3 \
    pyarrow==12.0.1

WORKDIR /app

COPY streaming_app.py /app/streaming_app.py
COPY zscore.py /app/zscore.py
