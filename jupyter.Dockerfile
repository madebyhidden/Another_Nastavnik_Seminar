FROM jupyter/scipy-notebook:python-3.11
RUN pip install --no-cache-dir psycopg2-binary pyarrow boto3 sqlalchemy s3fs
