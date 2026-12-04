FROM apache/spark:4.2.1-java21-python3

USER root
COPY requirements.txt /tmp/fp-streaming-requirements.txt
RUN python3 -m pip install --no-cache-dir -r /tmp/fp-streaming-requirements.txt
USER spark
