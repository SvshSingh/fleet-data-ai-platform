"""Fleet telemetry generator: eight robots, with the physics a fault model can learn from.

The robots, ids and message fields come from fleet-management-backend, whose recording
covers 15 minutes. That is too short to train on, so this module simulates weeks of the
same fleet and adds two sensors (motor temperature, vibration).

How faults happen (stated here because it bounds what the model can achieve):
  * about 70% are preceded by a degradation episode of 40-180 minutes in which
    temperature and vibration climb;
  * about 30% are sudden, with no warning at all, so no model can predict them;
  * one episode in five recovers by itself, so a perfect detector still raises
    false alarms.
"""

from __future__ import annotations

import argparse
import json
import random
import time
import uuid
from collections.abc import Iterator

ROBOTS = {
    "r1": "picker", "r2": "hauler", "r3": "picker", "r4": "hauler",
    "r5": "picker", "r6": "hauler", "r7": "picker", "r8": "hauler",
}
DEGRADATIONS_PER_DAY = 0.6
SUDDEN_FAULTS_PER_DAY = 0.2
SELF_RECOVERY = 0.2


class Robot:
    def __init__(self, robot_id: str, robot_type: str, rng: random.Random, step_s: float):
        self.id, self.type, self.rng, self.step = robot_id, robot_type, rng, step_s
        self.session = uuid.UUID(int=rng.getrandbits(128)).hex
        self.seq = 0
        self.x, self.y = rng.uniform(0, 800), rng.uniform(0, 400)
        self.battery = rng.uniform(40, 100)
        self.status, self.until = "idle", 0.0
        self.base_temp = rng.uniform(42, 48)
        self.base_vib = rng.uniform(0.25, 0.4)
        self.load = 0.0
        self.episode: tuple[float, float, float] | None = None  # start, end, severity

    def _next_status(self, t: float) -> None:
        if self.status == "error":
            self.status, minutes = "maintenance", self.rng.uniform(20, 60)
        elif self.battery < 20:
            self.status, minutes = "charging", self.rng.uniform(40, 70)
        else:
            self.status = self.rng.choices(
                ["idle", "active", "on_mission", "blocked"], [25, 35, 35, 5])[0]
            minutes = self.rng.uniform(5, 30)
        self.until = t + minutes * 60

    def tick(self, t: float) -> dict:
        rng, per_day = self.rng, self.step / 86400
        down = self.status in ("error", "maintenance")
        severity = 0.0
        if self.episode:
            start, end, peak = self.episode
            severity = peak * min(1.0, (t - start) / (end - start))
            if t >= end:
                self.episode = None
                if rng.random() > SELF_RECOVERY:
                    self.status, self.until = "error", t + rng.uniform(5, 25) * 60
        elif not down:
            if rng.random() < DEGRADATIONS_PER_DAY * per_day:
                self.episode = (t, t + rng.uniform(40, 180) * 60, rng.uniform(0.5, 1.2))
            elif rng.random() < SUDDEN_FAULTS_PER_DAY * per_day:
                self.status, self.until = "error", t + rng.uniform(5, 25) * 60
        if t >= self.until:
            self._next_status(t)

        moving = self.status in ("active", "on_mission")
        self.load += ((1.0 if moving else 0.0) - self.load) * min(1.0, self.step / 600)
        rate = 0.9 if self.status == "charging" else (-0.11 if moving else -0.03)
        self.battery = min(100.0, max(1.0, self.battery + rate * self.step / 60))
        if moving:
            self.x = min(800.0, max(0.0, self.x + rng.gauss(0, 8)))
            self.y = min(400.0, max(0.0, self.y + rng.gauss(0, 8)))

        self.seq += 1
        temp = self.base_temp + 9 * self.load + 11 * severity + rng.gauss(0, 1.5)
        vib = self.base_vib + 0.25 * self.load + 0.35 * severity + rng.gauss(0, 0.06)
        return {
            "robot_id": self.id, "robot_type": self.type, "session": self.session,
            "seq": self.seq, "ts": t, "x": round(self.x, 1), "y": round(self.y, 1),
            "status": self.status, "battery": round(self.battery, 1),
            "motor_temp_c": round(temp, 2), "vibration_g": round(max(0.0, vib), 3),
        }


def simulate(start: float, seconds: float, step_s: float = 30, seed: int = 7) -> Iterator[dict]:
    robots = [Robot(rid, kind, random.Random(f"{seed}:{rid}"), step_s)
              for rid, kind in ROBOTS.items()]
    for i in range(int(seconds / step_s)):
        for robot in robots:
            yield robot.tick(start + i * step_s)


def corrupt(event: dict, rng: random.Random) -> bytes:
    """A payload of the kinds that really turn up: truncated, wrong type, out of range."""
    choice = rng.randrange(3)
    if choice == 0:
        return json.dumps(event).encode()[:40]
    if choice == 1:
        return json.dumps({**event, "battery": "full"}).encode()
    return json.dumps({**event, "battery": 940}).encode()


def publish(project: str, topic: str, rate: float, seconds: float,
            duplicates: float, bad: float) -> dict:
    """Publish live telemetry to Pub/Sub, with duplicates and bad records mixed in."""
    from google.cloud import pubsub_v1

    client = pubsub_v1.PublisherClient()
    path = client.topic_path(project, topic)
    rng = random.Random()
    robots = [Robot(rid, kind, random.Random(), 5) for rid, kind in ROBOTS.items()]
    sent = {"events": 0, "duplicates": 0, "bad": 0}
    futures = []
    began = time.monotonic()
    while (elapsed := time.monotonic() - began) < seconds:
        # Send whatever is due by now, so the average rate holds even if a send is slow.
        while sent["events"] < elapsed * rate:
            now = time.time()
            event = robots[sent["events"] % len(robots)].tick(now)
            data = json.dumps(event).encode()
            attrs = {"event_ts": str(int(now * 1000))}
            futures.append(client.publish(path, data, **attrs))
            sent["events"] += 1
            if rng.random() < duplicates:
                futures.append(client.publish(path, data, **attrs))
                sent["duplicates"] += 1
            if rng.random() < bad:
                futures.append(client.publish(path, corrupt(event, rng), **attrs))
                sent["bad"] += 1
        futures = [f for f in futures if not f.done() or f.result() is None]
        time.sleep(0.02)
    for future in futures:
        future.result(timeout=60)
    return {**sent, "events_per_s": round(sent["events"] / (time.monotonic() - began), 1)}


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)
    h = sub.add_parser("history", help="write simulated history as JSON lines")
    h.add_argument("--days", type=float, default=60)
    h.add_argument("--step", type=float, default=30)
    h.add_argument("--out", required=True)
    s = sub.add_parser("publish", help="stream live telemetry to Pub/Sub")
    s.add_argument("--project", required=True)
    s.add_argument("--topic", default="fleet-telemetry")
    s.add_argument("--rate", type=float, default=100, help="events per second, whole fleet")
    s.add_argument("--seconds", type=float, default=300)
    s.add_argument("--duplicates", type=float, default=0.02)
    s.add_argument("--bad", type=float, default=0.01)
    a = p.parse_args()
    if a.cmd == "publish":
        print(json.dumps(publish(a.project, a.topic, a.rate, a.seconds, a.duplicates, a.bad)))
        return
    from fleet.schema import validate

    midnight = time.time() // 86400 * 86400
    count = 0
    with open(a.out, "w", encoding="utf-8") as fh:
        for event in simulate(midnight - a.days * 86400, a.days * 86400, a.step):
            fh.write(json.dumps(validate(event)) + "\n")
            count += 1
    print(f"wrote {count} events to {a.out}")


if __name__ == "__main__":
    main()
