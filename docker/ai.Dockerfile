FROM python:3.12-slim
RUN pip install --no-cache-dir torch==2.15.0 --index-url https://download.pytorch.org/whl/cpu
RUN pip install --no-cache-dir transformers==5.26.0 pandas==3.1.2 pyarrow==26.0.1
WORKDIR /app
