FROM python:3.13-slim-bookworm AS build
WORKDIR /build
COPY riffle-kubernetes-operator/requirements.txt .
RUN pip install --no-cache-dir --target=/packages -r requirements.txt \
    && pip install --no-cache-dir grpcio-tools==1.86.1
COPY riffle-proto/proto/uniffle.proto .
RUN python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. uniffle.proto

FROM python:3.13-slim-bookworm
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/packages
WORKDIR /app
COPY --from=build /packages /packages
COPY --from=build /build/uniffle_pb2*.py ./
COPY riffle-kubernetes-operator/controller.py riffle-kubernetes-operator/resources.py riffle-kubernetes-operator/models.py riffle-kubernetes-operator/upgrade.py \
     riffle-kubernetes-operator/decommission.py riffle-kubernetes-operator/scale_down.py ./
USER 65532:65532
ENTRYPOINT ["/packages/bin/kopf", "run", "--standalone", "controller.py"]
