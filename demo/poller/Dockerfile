FROM python:3.12-slim
RUN pip install --no-cache-dir kafka-python==2.0.3
COPY poller.py /poller.py
ENV PYTHONUNBUFFERED=1
CMD ["python", "/poller.py"]
