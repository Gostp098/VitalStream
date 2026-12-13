"""Simulateur VitalStream : N patients, 1 mesure / seconde / patient (F1).

Exemples :
  python simulator/simulator.py --patients 5 --duration 5            (affichage)
  python simulator/simulator.py --patients 500 --kafka               (vers Kafka)
  python simulator/simulator.py --patients 500 --kafka --truth-file benchmarks/results/ground_truth.jsonl
"""
import argparse
import json
import math
import random
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

WARDS = ["cardiologie", "reanimation", "urgences", "pediatrie", "medecine_generale"]
EPISODES = ("tachycardie", "hypoxie", "fievre")


class Patient:
    def __init__(self, idx, rng):
        self.pid = f"P-{idx:04d}"
        self.device = f"D-{idx:04d}"
        self.ward = WARDS[idx % len(WARDS)]
        self.hr = rng.uniform(62, 88)
        self.spo2 = rng.uniform(96, 99)
        self.temp = rng.uniform(36.4, 37.2)
        self.sys = rng.uniform(105, 125)
        self.dia = rng.uniform(65, 80)
        self.rr = rng.uniform(13, 18)
        self.battery = rng.uniform(60, 100)
        self.episode = None        # [type, secondes restantes]

    def step(self, rng, t, episode_rate):
        # Episodes anormaux : ~2 % des patients a un instant donne, 30 a 120 s
        if self.episode is None and rng.random() < episode_rate:
            self.episode = [rng.choice(EPISODES), rng.randint(30, 120)]
        kind = None
        if self.episode:
            kind = self.episode[0]
            self.episode[1] -= 1
            if self.episode[1] <= 0:
                self.episode = None

        circ = math.sin(t / 600.0)           # variation circadienne simplifiee
        hr = self.hr + 2 * circ + rng.gauss(0, 2)
        spo2 = self.spo2 + rng.gauss(0, 0.5)
        temp = self.temp + 0.1 * circ + rng.gauss(0, 0.05)
        if kind == "tachycardie":
            hr = rng.uniform(125, 150)
        elif kind == "hypoxie":
            spo2 = rng.uniform(85, 92)
        elif kind == "fievre":
            temp = rng.uniform(38.5, 40.0)
        self.battery = max(1.0, self.battery - 0.0005)

        return {
            "event_id": str(uuid.uuid4()),
            "patient_id": self.pid,
            "device_id": self.device,
            "ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
            "heart_rate": int(round(hr)),
            "spo2": round(min(100.0, spo2), 1),
            "temperature": round(temp, 1),
            "bp_sys": int(round(self.sys + rng.gauss(0, 3))),
            "bp_dia": int(round(self.dia + rng.gauss(0, 2))),
            "resp_rate": int(round(self.rr + rng.gauss(0, 1))),
            "ward": self.ward,
            "battery": int(self.battery),
            "scenario": "synthetic_anomaly" if kind else "normal",
            "_episode": kind,           # verite terrain (retiree avant envoi)
        }


def corrupt(event, rng):
    """~0,5 % de mesures corrompues, pour tester la validation et la DLQ."""
    if rng.random() < 0.5:
        event["heart_rate"] = rng.choice([-1, 301])
    else:
        event[rng.choice(["spo2", "temperature", "bp_sys"])] = None
    event["scenario"] = "simulated_sensor_error"
    return event


def main():
    ap = argparse.ArgumentParser(description="Generateur de constantes vitales synthetiques.")
    ap.add_argument("--patients", type=int, default=500)
    ap.add_argument("--interval", type=float, default=1.0, help="secondes entre deux mesures d'un patient")
    ap.add_argument("--duration", type=float, default=0, help="duree en secondes (0 = infini)")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--corrupt-rate", type=float, default=0.005)
    ap.add_argument("--episode-rate", type=float, default=0.0003,
                    help="probabilite par seconde qu'un patient entre en episode anormal")
    ap.add_argument("--truth-file", default="",
                    help="fichier .jsonl : episodes injectes (verite terrain pour precision/rappel)")
    ap.add_argument("--output", default="", help="fichier .jsonl de sortie")
    ap.add_argument("--kafka", action="store_true", help="envoyer vers Kafka")
    ap.add_argument("--kafka-server", default="localhost:9092")
    ap.add_argument("--topic", default="vitals.raw")
    args = ap.parse_args()
    if args.patients < 1 or args.interval <= 0:
        ap.error("--patients >= 1 et --interval > 0 requis")

    rng = random.Random(args.seed)
    patients = [Patient(i + 1, rng) for i in range(args.patients)]
    n_ticks = int(args.duration / args.interval) if args.duration > 0 else 0

    out = None
    truth = None
    producer = None
    open_ep = {}        # patient_id -> episode en cours
    try:
        if args.output:
            path = Path(args.output)
            path.parent.mkdir(parents=True, exist_ok=True)
            out = path.open("w", encoding="utf-8")
        if args.truth_file:
            tpath = Path(args.truth_file)
            tpath.parent.mkdir(parents=True, exist_ok=True)
            truth = tpath.open("w", encoding="utf-8")
        if args.kafka:
            from kafka import KafkaProducer
            print(f"Connexion a Kafka : {args.kafka_server}")
            producer = KafkaProducer(
                bootstrap_servers=args.kafka_server,
                key_serializer=lambda k: k.encode("utf-8"),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all", linger_ms=20,
            )
            print(f"Connecte. Topic : {args.topic}")

        sent, tick = 0, 0
        next_t = time.monotonic()
        while n_ticks == 0 or tick < n_ticks:
            for p in patients:
                ev = p.step(rng, tick, args.episode_rate)
                kind = ev.pop("_episode")

                # --- verite terrain : un enregistrement par episode termine ---
                if truth:
                    pid = ev["patient_id"]
                    if kind:
                        ep = open_ep.setdefault(
                            pid, {"patient_id": pid, "type": kind, "start": ev["ts"]})
                        ep["end"] = ev["ts"]
                    elif pid in open_ep:
                        truth.write(json.dumps(open_ep.pop(pid)) + "\n")
                        truth.flush()

                if rng.random() < args.corrupt_rate:
                    ev = corrupt(ev, rng)
                if producer:
                    producer.send(args.topic, key=ev["patient_id"], value=ev)
                if out:
                    out.write(json.dumps(ev) + "\n")
                if not producer and not out:
                    print(json.dumps(ev))
                sent += 1
            tick += 1
            if producer and tick % 10 == 0:
                print(f"[{tick}s] {sent} messages envoyes")
            next_t += args.interval
            delay = next_t - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            elif delay < -5 and tick % 10 == 0:
                print("ATTENTION : le simulateur n'arrive pas a tenir le debit demande")
    except KeyboardInterrupt:
        print("\nArret demande.")
    finally:
        if truth:
            for ep in open_ep.values():          # episodes encore ouverts a l'arret
                truth.write(json.dumps(ep) + "\n")
            truth.close()
        if producer:
            producer.flush()
            producer.close()
        if out:
            out.close()
        print(f"Termine : {sent} messages.")


if __name__ == "__main__":
    main()
