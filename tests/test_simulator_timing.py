from simulator.quickcart_simulator import target_event_count


def test_finite_run_target_is_an_integer():
    target = target_event_count(10.0, 10)
    assert target == 100
    assert isinstance(target, int)


def test_fractional_rate_produces_a_finite_integer_target():
    assert target_event_count(0.2, 60) == 12


def test_zero_duration_means_run_until_interrupted():
    assert target_event_count(100.0, 0) is None


def test_positive_rate_and_duration_produce_at_least_one_event():
    assert target_event_count(0.01, 1) == 1
