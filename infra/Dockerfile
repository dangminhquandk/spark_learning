# 1. Sử dụng hệ điều hành Linux Debian nhẹ có Python 3.10
FROM python:3.10-slim-bookworm

# 2. Cài đặt OpenJDK 17 & sbt 1.10.7 (khớp môi trường Spark 4.1.2 / PRISM / Titian)
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        openjdk-17-jdk-headless \
        ca-certificates \
        curl \
        procps && \
    curl -fSL https://github.com/sbt/sbt/releases/download/v1.10.7/sbt-1.10.7.tgz | tar xz -C /opt && \
    ln -sfn /opt/sbt/bin/sbt /usr/local/bin/sbt && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# 3. Thiết lập biến môi trường JAVA_HOME
RUN ln -sfn /usr/lib/jvm/java-17-openjdk-* /usr/lib/jvm/java-17-openjdk
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk
ENV PATH=$JAVA_HOME/bin:$PATH

# 4. Thư mục làm việc bên trong container
WORKDIR /app

# 5. Cài đặt thư viện Python (PySpark, GraphFrames, Psutil)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 6. Mở cổng 4040 (Spark Web UI) và 8888 (Jupyter Lab)
EXPOSE 4040 8888

# Mở sẵn terminal bash
CMD ["bash"]
