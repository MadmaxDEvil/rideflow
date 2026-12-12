FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY simulator/ simulator/
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "-m", "simulator"]
