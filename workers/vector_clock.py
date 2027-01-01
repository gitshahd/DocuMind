class VectorClock:
    def __init__(self, workers=None):
        self.clock = {}

        if workers:
            for worker in workers:
                self.clock[worker] = 0

    def increment(self, worker_id):
        self.clock[worker_id] = self.clock.get(worker_id, 0) + 1

    def update(self, other_clock):
        for worker, timestamp in other_clock.items():
            self.clock[worker] = max(
                self.clock.get(worker, 0),
                timestamp
            )

    def copy(self):
        return self.clock.copy()

    def compare(self, other_clock):
        if isinstance(other_clock, VectorClock):
            other_clock = other_clock.clock

        less = False
        greater = False

        workers = set(self.clock) | set(other_clock)

        for worker in workers:
            a = self.clock.get(worker, 0)
            b = other_clock.get(worker, 0)

            if a < b:
                less = True
            elif a > b:
                greater = True

        if less and greater:
            return "concurrent"
        elif less:
            return "before"
        elif greater:
            return "after"
        else:
            return "equal"