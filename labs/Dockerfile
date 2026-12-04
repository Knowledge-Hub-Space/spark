# Image lab = image Spark chính thức + pandas/pyarrow (cần cho pandas UDF, Python Data Source, transformWithStateInPandas (cần thêm grpcio/protobuf cho state server))
ARG BASE=apache/spark:4.0.0-python3
FROM ${BASE}
USER root
RUN pip install --no-cache-dir pyarrow pandas numpy grpcio grpcio-status protobuf googleapis-common-protos pyyaml zstandard
