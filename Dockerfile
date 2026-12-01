FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY feedpulse ./feedpulse
COPY connectors ./connectors

RUN useradd --system --uid 10001 feedpulse && mkdir -p /var/lib/feedpulse && chown feedpulse /var/lib/feedpulse
USER feedpulse

ENV PYTHONUNBUFFERED=1 FEEDPULSE_CONNECTORS_DIR=/app/connectors
EXPOSE 9464
ENTRYPOINT ["python", "-m", "feedpulse"]
CMD ["run"]
