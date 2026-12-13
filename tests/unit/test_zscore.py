import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "spark-jobs"))

from zscore import BaselineRegistry, RollingBaseline


def test_none_when_baseline_too_short():
    b = RollingBaseline(min_samples=30)
    results = [b.update(75) for _ in range(30)]
    assert all(r is None for r in results)


def test_spike_is_detected():
    rng = random.Random(42)
    b = RollingBaseline()
    for _ in range(100):
        b.update(rng.gauss(75, 2))
    z = b.update(140)
    assert z is not None and z > 3
    assert b.is_anomaly(z)


def test_constant_values_do_not_crash():
    b = RollingBaseline()
    for _ in range(100):
        assert b.update(75) is None  # ecart-type nul -> pas de z-score


def test_one_baseline_per_patient_and_metric():
    reg = BaselineRegistry(min_samples=5)
    rng = random.Random(1)
    for _ in range(50):
        reg.check("P-0001", "heart_rate", rng.gauss(70, 1))
        reg.check("P-0002", "heart_rate", rng.gauss(110, 1))
    # 110 est normal pour P-0002 mais anormal pour P-0001
    _, anomaly_p2 = reg.check("P-0002", "heart_rate", 110)
    _, anomaly_p1 = reg.check("P-0001", "heart_rate", 110)
    assert not anomaly_p2
    assert anomaly_p1