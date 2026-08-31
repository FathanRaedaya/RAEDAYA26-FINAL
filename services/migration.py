"""Inter-island migration: migrant codec, queue/RabbitMQ channels, and the migration policy"""

from __future__ import annotations

import base64
import json
import queue
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass

import numpy as np

from ga.individual import Individual, Population
from ga.operators import TournamentSelection

from .serialization import pack_chromosome, unpack_chromosome


# migrant codec
@dataclass
class Migrant:
    chromosome: bytes   # packed bits, same codec as gRPC evaluation
    length: int
    fitness: float


def migrant_from(ind: Individual) -> Migrant:
    return Migrant(chromosome=pack_chromosome(ind.genome),
                   length=len(ind.genome), fitness=ind.fitness)


def to_individual(m: Migrant) -> Individual:
    return Individual(genome=unpack_chromosome(m.chromosome, m.length),
                      fitness=m.fitness)


def encode_migrants(migrants: list[Migrant]) -> bytes:
    """Wire encoding for broker transport (chromosome bytes base64-wrapped)."""
    return json.dumps([
        {"c": base64.b64encode(m.chromosome).decode(), "l": m.length,
         "f": m.fitness} for m in migrants
    ]).encode()


def decode_migrants(payload: bytes) -> list[Migrant]:
    return [Migrant(chromosome=base64.b64decode(d["c"]), length=d["l"],
                    fitness=d["f"]) for d in json.loads(payload.decode())]


#  channels
class MigrationChannel(ABC):
    """Send migrants downstream; receive whatever has arrived, non-blocking."""

    @abstractmethod
    def send(self, migrants: list[Migrant]) -> None: ...

    @abstractmethod
    def receive_all(self) -> list[Migrant]: ...

    def close(self) -> None:
        pass


class QueueMigrationChannel(MigrationChannel):
    """Channel over queue-like objects (queue.Queue or multiprocessing.Queue).
    inbox is this island's queue; outbox is the downstream neighbour's."""

    def __init__(self, inbox, outbox):
        self.inbox = inbox
        self.outbox = outbox

    def send(self, migrants):
        self.outbox.put(migrants)

    def receive_all(self):
        arrived: list[Migrant] = []
        while True:
            try:
                arrived.extend(self.inbox.get_nowait())
            except queue.Empty:
                return arrived


class RabbitMQChannel(MigrationChannel):
    """Broker channel: island i publishes to island (i+1) mod I's queue.
    Queue names include a run id; the inbound queue is purged on construction."""

    def __init__(self, host: str, run_id: str, island_index: int,
                 island_count: int):
        import pika
        self._conn = pika.BlockingConnection(pika.ConnectionParameters(host))
        self._ch = self._conn.channel()
        self._inbox = f"migration-{run_id}-i{island_index}"
        self._outbox = f"migration-{run_id}-i{(island_index + 1) % island_count}"
        for q in (self._inbox, self._outbox):
            self._ch.queue_declare(queue=q, durable=False)
        self._ch.queue_purge(self._inbox)

    def send(self, migrants):
        self._ch.basic_publish(exchange="", routing_key=self._outbox,
                               body=encode_migrants(migrants))

    def receive_all(self):
        arrived: list[Migrant] = []
        while True:
            method, _props, body = self._ch.basic_get(self._inbox,
                                                      auto_ack=True)
            if method is None:
                return arrived
            arrived.extend(decode_migrants(body))

    def close(self):
        try:
            self._conn.close()
        except Exception:
            pass


#  global stop signal
class BrokerStopSignal:
    """Broker-mediated global stop with multiprocessing.Event's set/is_set
    surface, so it drops into IslandGA's optimum_event slot unchanged.

    One fanout exchange per run carries the STOP; every participant binds its
    own exclusive queue, so a message published by any island reaches all of
    them. Exchange and queue are run-scoped and the queue is purged on
    construction: a STOP left over from an earlier run must never halt a new
    one. Caveat: a participant that binds after a STOP was published will not
    see it (islands bind at process start, so this window is not reached).
    """

    def __init__(self, host: str, run_id: str):
        import pika
        self._conn = pika.BlockingConnection(pika.ConnectionParameters(host))
        self._ch = self._conn.channel()
        self._exchange = f"stop-{run_id}"
        # Non-durable so it dies with the broker; not auto-delete, because an
        # island that finishes and disconnects must not pull the exchange out
        # from under the islands still publishing.
        self._ch.exchange_declare(exchange=self._exchange,
                                  exchange_type="fanout",
                                  durable=False, auto_delete=False)
        # Server-named exclusive queue: private to this connection and removed
        # when it closes, so no STOP can outlive the process that missed it.
        declared = self._ch.queue_declare(queue="", exclusive=True)
        self._queue = declared.method.queue
        self._ch.queue_bind(exchange=self._exchange, queue=self._queue)
        self._ch.queue_purge(self._queue)
        self._seen = False

    def set(self) -> None:
        """Publish one STOP. Idempotent under concurrent publishers; latches
        locally so is_set() is immediately true for the caller."""
        self._ch.basic_publish(exchange=self._exchange, routing_key="",
                               body=b"STOP")
        self._seen = True

    def is_set(self) -> bool:
        """Non-blocking poll of this participant's own queue. Latched: after
        the first sighting no further round trips are made."""
        if self._seen:
            return True
        method, _props, _body = self._ch.basic_get(self._queue, auto_ack=True)
        if method is not None:
            self._seen = True
        return self._seen

    def close(self) -> None:
        try:
            self._conn.close()
        except Exception:
            pass


# policy
class MigrationPolicy:
    """Every ``interval`` generations: tournament-select ``size`` emigrants,
    send downstream, and replace the worst with arrivals. Non-blocking."""

    def __init__(self, channel: MigrationChannel, interval: int = 10,
                 size: int = 5, tournament_k: int = 2):
        self.channel = channel
        self.interval = interval
        self.size = size
        self._select = TournamentSelection(k=tournament_k)
        self.overhead_total_s = 0.0
        self.sent = 0
        self.received = 0

    def apply(self, generation: int, population: Population, rng,
              maximize: bool) -> Population:
        if generation == 0 or generation % self.interval != 0:
            return population
        t0 = time.perf_counter()

        # Emigrate: copies of tournament-selected individuals go downstream.
        emigrants = self._select.select(population, self.size, maximize, rng)
        self.channel.send([migrant_from(ind) for ind in emigrants])
        self.sent += len(emigrants)

        # Immigrate: whatever has arrived replaces the worst individuals.
        arrivals = self.channel.receive_all()
        if arrivals:
            arrivals = arrivals[: len(population)]  # cap at sub-pop size
            members = sorted(population.members, key=lambda i: i.fitness,
                             reverse=not maximize)  # worst first
            for i, m in enumerate(arrivals):
                members[i] = to_individual(m)
            population = Population(members)
            self.received += len(arrivals)

        self.overhead_total_s += time.perf_counter() - t0
        return population
