from workers.vector_clock import VectorClock


def test_increment():
    clock = VectorClock(["worker-1", "worker-2"])
    clock.increment("worker-1")

    assert clock.clock["worker-1"] == 1
    assert clock.clock["worker-2"] == 0


def test_update():
    a = VectorClock(["worker-1", "worker-2"])
    b = VectorClock(["worker-1", "worker-2"])

    a.increment("worker-1")
    b.increment("worker-1")
    b.increment("worker-2")

    a.update(b.clock)

    assert a.compare(b) == "equal"


def test_before():
    a = VectorClock(["worker-1"])
    b = VectorClock(["worker-1"])

    a.increment("worker-1")
    b.increment("worker-1")
    b.increment("worker-1")

    assert a.compare(b) == "before"


def test_concurrent():
    a = VectorClock(["worker-1", "worker-2"])
    b = VectorClock(["worker-1", "worker-2"])

    a.increment("worker-1")
    b.increment("worker-2")

    assert a.compare(b) == "concurrent"


def test_equal():
    a = VectorClock(["worker-1"])
    b = VectorClock(["worker-1"])

    assert a.compare(b) == "equal"