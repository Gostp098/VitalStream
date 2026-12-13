"""Detection d'anomalies par z-score sur une ligne de base glissante (F6)."""
from collections import deque
from math import sqrt


class RollingBaseline:
    """Ligne de base glissante pour UNE constante d'UN patient."""

    def __init__(self, window=300, min_samples=30, threshold=3.0):
        self.values = deque(maxlen=window)  # les plus anciennes sortent seules
        self.min_samples = min_samples
        self.threshold = threshold

    def update(self, value):
        """Renvoie le z-score de `value`, ou None si on ne peut pas le calculer.

        La valeur est comparee a la ligne de base AVANT d'y etre ajoutee.
        """
        z = None
        n = len(self.values)
        if n >= self.min_samples:
            mean = sum(self.values) / n
            variance = sum((v - mean) ** 2 for v in self.values) / n
            std = sqrt(variance)
            if std > 0:  # evite la division par zero
                z = (value - mean) / std
        self.values.append(value)
        return z

    def is_anomaly(self, z):
        return z is not None and abs(z) > self.threshold


class BaselineRegistry:
    """Une RollingBaseline par couple (patient_id, metric)."""

    def __init__(self, **baseline_kwargs):
        self.baseline_kwargs = baseline_kwargs
        self.baselines = {}

    def check(self, patient_id, metric, value):
        key = (patient_id, metric)
        if key not in self.baselines:
            self.baselines[key] = RollingBaseline(**self.baseline_kwargs)
        baseline = self.baselines[key]
        z = baseline.update(value)
        return z, baseline.is_anomaly(z)