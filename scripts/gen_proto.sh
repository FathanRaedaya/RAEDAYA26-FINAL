#!/usr/bin/env bash
# Generate gRPC Python stubs from proto/fitness.proto.
# Run once per environment (requires network for pip):
#   pip install grpcio grpcio-tools
#   ./scripts/gen_proto.sh
set -euo pipefail
cd "$(dirname "$0")/.."
python -m grpc_tools.protoc \
  --proto_path=proto \
  --python_out=proto \
  --grpc_python_out=proto \
  proto/fitness.proto
# Fix the relative import in the generated grpc module.
sed -i 's/^import fitness_pb2/from . import fitness_pb2/' proto/fitness_pb2_grpc.py
echo "Generated proto/fitness_pb2.py and proto/fitness_pb2_grpc.py"
