import json

from services.saarthi_metrics import counter_rate, percentile, read_batch_metrics


def test_counter_rate_uses_delta_over_elapsed_time():
    assert counter_rate(150, 50, 10.0) == 10.0


def test_counter_rate_first_sample_and_counter_reset_are_zero():
    assert counter_rate(50, None, 10.0) == 0.0
    assert counter_rate(10, 50, 10.0) == 0.0


def test_percentile_uses_nearest_rank():
    assert percentile([1, 2, 3, 4, 5], 0.95) == 5.0


def test_read_batch_metrics_adds_historical_and_live_sections(tmp_path):
    gold = tmp_path / "gold"
    gold.mkdir()
    (gold / "_quickcart_batch_metrics.json").write_text(
        json.dumps({
            "bronze": {"gold_rows": 0, "dq_checks_passed": 2},
            "historical": {"gold_rows": 100, "dq_checks_passed": 5},
            "live": {"gold_rows": 20, "dq_checks_passed": 2},
        }),
        encoding="utf-8",
    )
    assert read_batch_metrics(tmp_path) == {"gold_rows": 120, "dq_checks": 9}
