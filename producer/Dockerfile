FROM python:3.11

WORKDIR /app

RUN pip install kafka-python faker

COPY . .

CMD ["python","cdr_producer.py"]