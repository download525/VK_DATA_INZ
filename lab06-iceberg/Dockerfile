FROM apache/spark:3.5.5-scala2.12-java17-python3-ubuntu
USER root
RUN python3 -m pip install --no-cache-dir --timeout 100 "pyiceberg[pyarrow,sql-sqlite]==0.10.0" "pyarrow==19.0.1" "boto3==1.40.50"
WORKDIR /lab
ENTRYPOINT ["/opt/spark/bin/spark-submit","--master","local[4]","--driver-memory","2g","pipeline.py"]
