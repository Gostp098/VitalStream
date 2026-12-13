"""Filtrage des alertes répétitives (Anti-Alert Storm)."""

from time import time


class AlertStormFilter:
    """Limite les alertes répétitives par patient, métrique et gravité."""

    def __init__(self, cooldown_seconds=300):
        self.cooldown_seconds = cooldown_seconds
        self.last_alerts = {}

    def should_emit(self, patient_id, metric, severity, now=None):
        if now is None:
            now = time()

        key = (patient_id, metric, severity)
        previous_time = self.last_alerts.get(key)

        if previous_time is None or now - previous_time >= self.cooldown_seconds:
            self.last_alerts[key] = now
            return True

        return False
