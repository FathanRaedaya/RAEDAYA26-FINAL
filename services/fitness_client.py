"""Fitness clients for the GA Worker: gRPC (production) and in-process
(local runs/tests) behind one interface. Both record per-call latency."""

from __future__ import annotations

import time
from abc import ABC, abstractmethod

import numpy as np

from problems import PPeaks
from .serialization import pack_chromosome, unpack_chromosome


class FitnessClient(ABC):
    """Synchronous per-chromosome evaluation with latency capture."""

    def __init__(self):
        self.latencies_ms: list[float] = []

    @abstractmethod
    def _call(self, genome: np.ndarray) -> float:
        ...

    def evaluate(self, genome: np.ndarray) -> float:
        t0 = time.perf_counter()
        fitness = self._call(genome)
        self.latencies_ms.append((time.perf_counter() - t0) * 1000.0)
        return fitness

    def latency_stats(self) -> tuple[float | None, float | None]:
        """(mean_ms, max_ms) across all calls this run, or (None, None)."""
        if not self.latencies_ms:
            return None, None
        return (sum(self.latencies_ms) / len(self.latencies_ms),
                max(self.latencies_ms))

    def reset(self) -> None:
        self.latencies_ms.clear()

    def close(self) -> None:
        pass


class InProcessFitnessClient(FitnessClient):
    """Same contract without a network. Still round-trips each chromosome
    through the wire codec so the gRPC byte path is exercised."""

    def __init__(self, length: int, peak_count: int, peak_seed: int):
        super().__init__()
        self._fitness = PPeaks(length=length, peaks=peak_count, peak_seed=peak_seed)
        self._length = length

    def _call(self, genome: np.ndarray) -> float:
        wire = pack_chromosome(genome)
        return self._fitness.evaluate(unpack_chromosome(wire, self._length))


class GrpcFitnessClient(FitnessClient):
    """Blocking unary gRPC call to the Fitness Service. grpcio and the
    generated stubs are imported lazily so they stay optional."""

    def __init__(self, target: str, length: int, peak_count: int, peak_seed: int):
        super().__init__()
        import grpc
        from proto import fitness_pb2, fitness_pb2_grpc

        self._pb2 = fitness_pb2
        self._channel = grpc.insecure_channel(
            target,
            options=[
                ("grpc.keepalive_time_ms", 30000),
                ("grpc.max_receive_message_length", 1 << 20),
            ],
        )
        self._stub = fitness_pb2_grpc.FitnessServiceStub(self._channel)
        self._length = length
        self._peak_count = peak_count
        self._peak_seed = peak_seed

    def _call(self, genome: np.ndarray) -> float:
        request = self._pb2.EvaluateRequest(
            chromosome=pack_chromosome(genome),
            length=self._length,
            peak_count=self._peak_count,
            peak_seed=self._peak_seed,
        )
        return self._stub.Evaluate(request).fitness

    def close(self) -> None:
        self._channel.close()
