FROM apache/flink:1.18.1-scala_2.12-java11

# Install Python 3 + pip (Debian Bookworm ships Python 3.11)
RUN apt-get update -y && \
    apt-get install -y --no-install-recommends python3 python3-pip wget && \
    rm -rf /var/lib/apt/lists/* && \
    ln -sf /usr/bin/python3 /usr/bin/python

# Install PyFlink and PostgreSQL driver
COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir --break-system-packages -r /tmp/requirements.txt

# Kafka SQL connector JAR — must be in /opt/flink/lib for Flink to find it
RUN wget -q -P /opt/flink/lib/ \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/1.18.1/flink-sql-connector-kafka-1.18.1.jar

# Copy the PyFlink job
COPY job.py /opt/flink/jobs/job.py
