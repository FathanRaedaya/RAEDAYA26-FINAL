"""Fitness Service: stateless gRPC evaluation endpoint.
Run:  python -m services.fitness_server --port 50051
"""

from __future__ import annotations

import argparse
import threading
from concurrent import futures

from problems import PPeaks
from .serialization import unpack_chromosome


class _InstanceCache:
    """Caches built PPeaks instances so repeated requests for the same
    (length, peak_count, peak_seed) skip rebuilding the peak matrix."""

    def __init__(self, max_entries: int = 64):
        self._lock = threading.Lock()
        self._cache: dict[tuple[int, int, int], PPeaks] = {}
        self._max = max_entries

    def get(self, length: int, peak_count: int, peak_seed: int) -> PPeaks:
        key = (length, peak_count, peak_seed)
        with self._lock:
            inst = self._cache.get(key)
            if inst is None:
                if len(self._cache) >= self._max:
                    self._cache.pop(next(iter(self._cache)))  # drop oldest
                inst = PPeaks(length=length, peaks=peak_count, peak_seed=peak_seed)
                self._cache[key] = inst
            return inst


def build_servicer():
    """Constructed lazily so the module imports without grpcio installed."""
    from proto import fitness_pb2, fitness_pb2_grpc

    cache = _InstanceCache()

    class FitnessServicer(fitness_pb2_grpc.FitnessServiceServicer):
        def Evaluate(self, request, context):
            instance = cache.get(request.length, request.peak_count, request.peak_seed)
            genome = unpack_chromosome(request.chromosome, request.length)
            return fitness_pb2.EvaluateResponse(fitness=instance.evaluate(genome))

    return FitnessServicer(), fitness_pb2_grpc


def serve(port: int, max_workers: int) -> None:
    import grpc

    servicer, pb2_grpc = build_servicer()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=max_workers))
    pb2_grpc.add_FitnessServiceServicer_to_server(servicer, server)
    server.add_insecure_port(f"[::]:{port}")
    server.start()
    print(f"FitnessService listening on :{port} ({max_workers} workers)")
    server.wait_for_termination()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="P-PEAKS Fitness Service (gRPC).")
    parser.add_argument("--port", type=int, default=50051)
    parser.add_argument("--workers", type=int, default=8,
                        help="thread pool size for concurrent requests")
    args = parser.parse_args()
    serve(args.port, args.workers)
