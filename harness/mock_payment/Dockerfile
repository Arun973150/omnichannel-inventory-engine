# Tiny image for the fake payment provider used in local runs and chaos tests.
FROM python:3.12-alpine
RUN pip install --no-cache-dir "fastapi>=0.115" "uvicorn>=0.32" \
 && adduser -S -D -H -u 10001 app \
 && mkdir /data && chown app /data
WORKDIR /srv
COPY app.py ./mock_payment.py
USER app
EXPOSE 8000
CMD ["uvicorn", "mock_payment:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
