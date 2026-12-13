import importlib.util
from pathlib import Path

module_path = Path(__file__).resolve().parents[2] / "spark-jobs" / "anti_alert_storm.py"

spec = importlib.util.spec_from_file_location("anti_alert_storm", module_path)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)

AlertStormFilter = module.AlertStormFilter


def test_first_alert_is_emitted():
    f = AlertStormFilter(300)
    assert f.should_emit("P001", "heart_rate", "WARNING", now=1000)


def test_repeated_alert_is_blocked():
    f = AlertStormFilter(300)
    assert f.should_emit("P001", "heart_rate", "WARNING", now=1000)
    assert not f.should_emit("P001", "heart_rate", "WARNING", now=1100)


def test_alert_is_emitted_after_cooldown():
    f = AlertStormFilter(300)
    assert f.should_emit("P001", "heart_rate", "WARNING", now=1000)
    assert f.should_emit("P001", "heart_rate", "WARNING", now=1300)


def test_different_severity_is_independent():
    f = AlertStormFilter(300)
    assert f.should_emit("P001", "heart_rate", "WARNING", now=1000)
    assert f.should_emit("P001", "heart_rate", "CRITICAL", now=1001)
