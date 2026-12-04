# Lab 07: Các tính năng Spark 4.x trên bài SuperMart

Cần image lab (image Spark + pandas/pyarrow/grpcio/pyyaml/zstandard):

```bash
cd labs
./build-image.sh 4.0.0   # -> spark-lab:4.0.0
./build-image.sh 4.1.4   # -> spark-lab:4.1.4
```

| Script | Image | Chạy | Nội dung |
|---|---|---|---|
| `a_variant_pds.py` | 4.0.0 | `SPARK4_IMAGE=spark-lab:4.0.0 ./run.sh 07_spark4_on_supermart/a_variant_pds.py spark4` | VARIANT trên payload JSON; Python Data Source (1 partition = 1 task) |
| `b_streaming_tws.py` | 4.0.0 | `SPARK4_IMAGE=spark-lab:4.0.0 ./run.sh 07_spark4_on_supermart/b_streaming_tws.py spark4` | `transformWithStateInPandas` qua 3 micro-batch + State Data Source |
| `run_pipeline.sh` (+ `pipeline/`) | 4.1.4 | `docker run --rm -u 0 -v "$PWD":/labs -w /tmp spark-lab:4.1.4 bash /labs/07_spark4_on_supermart/run_pipeline.sh` | Declarative Pipelines: 4 materialized view, đồ thị phụ thuộc |
| `run_connect.sh` (+ `c_connect.py`) | 4.1.4 | `docker run --rm -u 0 -v "$PWD":/labs -w /tmp spark-lab:4.1.4 bash /labs/07_spark4_on_supermart/run_connect.sh` | Spark Connect: client không có JVM, plan protobuf, kết quả Arrow |

Liên quan: [docs/03-core-flow.md](../../docs/03-core-flow.md) Phần 3.
