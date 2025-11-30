FROM python:3.10-slim

WORKDIR /app

COPY app.py /app/app.py
COPY products.json /app/products.json

RUN pip install flask flask-cors kafka-python

EXPOSE 5000

CMD ["python", "app.py"]
