FROM python:3.13-slim
WORKDIR /app
RUN pip install --no-cache-dir boto3==1.45.8
COPY lab03-mapreduce/mapreduce.py lab03-mapreduce/storage.py lab04-zookeeper/pairs.py ./
COPY lab03-mapreduce/results/skills2.json lab05-kubernetes/job.py ./
ENTRYPOINT ["python", "-u", "job.py"]
