Person 3 - Stream Consumer

Requirements:
pip install kafka-python

Run:
1. Ensure Kafka is running on localhost:9092.
2. Ensure topic 'air_quality_raw' exists.
3. Run producer.py.
4. Run:
   python consumer.py

Note:
The assignment requires a temperature rolling average.
The current producer does not publish temperature, so the consumer stores NULL
until that field becomes available.
