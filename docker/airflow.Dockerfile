FROM apache/airflow:3.4.0-python3.12
USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
      default-jre-headless procps curl unzip \
 && curl -sSL https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip -o /tmp/aws.zip \
 && unzip -q /tmp/aws.zip -d /tmp && /tmp/aws/install && rm -rf /tmp/aws* \
 && mkdir -p /opt/pipeline && chown airflow /opt/pipeline
USER airflow
# Keep pipeline libraries apart from Airflow's own, to avoid version clashes
ENV PIP_USER=false
RUN python -m venv /opt/pipeline \
 && /opt/pipeline/bin/pip install --no-cache-dir torch==2.15.0 \
      --index-url https://download.pytorch.org/whl/cpu \
 && /opt/pipeline/bin/pip install --no-cache-dir pyspark==4.1.2 numpy \
      transformers==5.26.0 pandas==3.1.2 pyarrow==26.0.1 \
 && mkdir -p /opt/airflow/project/data
RUN /opt/pipeline/bin/pip install --no-cache-dir 'psycopg[binary]==3.3.9'
