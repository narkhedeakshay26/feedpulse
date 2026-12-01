from feedpulse.cycles import CycleTracker, classify


def test_successful_cycle_records_counts(spec, rules):
    t = CycleTracker(spec, rules)
    t.feed(100, "cycle start")
    t.feed(101, "fetched 3 alerts")
    t.feed(102, "sent 3 records")
    t.feed(103, "cycle end")
    assert t.last.cause == "ok"
    assert (t.last.fetched, t.last.sent, t.last.end) == (3, 3, 103)
    assert t.last_ok_end == 103
    assert t.count(103, 3600) == 1


def test_first_error_line_decides_the_cause(spec, rules):
    t = CycleTracker(spec, rules)
    t.feed(100, "cycle start")
    t.feed(101, "[ERROR] api returned 403 Forbidden")
    t.feed(102, "[ERROR] api returned 429 Too Many Requests")
    t.feed(103, "cycle end")
    assert t.last.cause == "permission"
    assert t.count(103, 3600, failed=True) == 1
    assert t.failed_by_cause(103, 3600) == {"permission": 1}


def test_lowercase_error_word_does_not_fail_a_cycle(spec, rules):
    t = CycleTracker(spec, rules)
    t.feed(100, "cycle start")
    t.feed(101, "0 errors, all good")
    t.feed(102, "cycle end")
    assert t.last.cause == "ok"


def test_new_start_closes_unfinished_cycle_as_failed(spec, rules):
    t = CycleTracker(spec, rules)
    t.feed(100, "cycle start")
    t.feed(200, "cycle start")
    assert t.last.cause == "other"
    assert t.last.error == CycleTracker.INTERRUPTED
    assert t.open is not None


def test_lines_before_the_first_start_are_ignored(spec, rules):
    t = CycleTracker(spec, rules)
    t.feed(100, "cycle end")
    t.feed(101, "[ERROR] boom")
    assert t.last is None
    assert t.last_error == (101, "[ERROR] boom")


def test_old_cycles_are_pruned(spec, rules):
    t = CycleTracker(spec, rules, keep_seconds=100)
    t.feed(0, "cycle start")
    t.feed(1, "cycle end")
    t.feed(500, "cycle start")
    t.feed(501, "cycle end")
    assert len(t.closed) == 1


def test_default_classification(rules):
    assert classify("token request failed: invalid_client", rules) == "token"
    assert classify("HTTP 401 Unauthorized", rules) == "permission"
    assert classify("429 Too Many Requests", rules) == "throttled"
    assert classify("KafkaTimeoutError: failed to update metadata", rules) == "sink"
    assert classify("503 Service Unavailable", rules) == "api"
    assert classify("KeyError: 'cursor'", rules) == "other"
