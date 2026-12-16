# Simulateur en continu (service "simulator" du docker-compose).
FROM python:3.12-slim
RUN pip install --no-cache-dir kafka-python==3.0.13
WORKDIR /app
COPY simulator.py /app/simulator.py
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "/app/simulator.py"]
