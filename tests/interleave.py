"""
Runs several actors in turns that are fixed in advance, switching at storage operations.

Each actor works on its own Table object, as a separate process would. `watch(table)` makes
every storage operation of that table a switching point. A schedule is a list of
(actor, operations) pairs; when it is used up, the actors run to their end in order. An
actor that waits calls `yield_turn` and lets the others run.
"""
import threading

OPERATIONS = (
    "read_file", "read_file_with_etag", "write_file", "write_control_file", "write_markers", "exists",
    "has_content", "missing_files", "list_files", "list_files_with_mtime", "delete_file", "delete_files",
    "create_exclusive",
)


class Schedule:
    def __init__(self, turns, order):
        self._turns = list(turns)
        self._order = list(order)
        self._done = set()
        self._changed = threading.Condition()
        self._local = threading.local()
        self._current, self._left = None, 0
        self.trace = []
        self._next()

    def _next(self):
        while self._turns:
            actor, operations = self._turns.pop(0)
            if actor not in self._done and operations > 0:
                self._current, self._left = actor, operations
                return
        remaining = [a for a in self._order if a not in self._done]
        self._current, self._left = (remaining[0], float("inf")) if remaining else (None, 0)

    def _await_turn(self, actor):
        if not self._changed.wait_for(lambda: self._current == actor, timeout=60):
            raise RuntimeError(f"{actor} never got its turn: {self.trace}")

    def step(self, operation):
        actor = getattr(self._local, "actor", None)
        if actor is None or getattr(self._local, "inside", False):
            return False
        with self._changed:
            if self._left <= 0:
                self._next()
                self._changed.notify_all()
            self._await_turn(actor)
            self._left -= 1
            self.trace.append((actor, operation))
        return True

    def yield_turn(self, _seconds=0):
        actor = getattr(self._local, "actor", None)
        if actor is None:
            return
        with self._changed:
            others = [a for a in self._order if a != actor and a not in self._done]
            if not others:
                return
            self._current, self._left = others[0], float("inf")
            self._changed.notify_all()
            self._changed.wait_for(lambda: self._current == actor or others[0] in self._done, timeout=60)
            self._current, self._left = actor, float("inf")
            self._changed.notify_all()

    def watch(self, table):
        storage = table.storage

        def wrap(name):
            original = getattr(storage, name)

            def operation(*args, **kwargs):
                counted = self.step(name)
                if counted:
                    self._local.inside = True
                try:
                    return original(*args, **kwargs)
                finally:
                    if counted:
                        self._local.inside = False

            setattr(storage, name, operation)

        for name in OPERATIONS:
            wrap(name)
        return table

    def run(self, **actors):
        results = {}

        def body(name, action):
            self._local.actor = name
            try:
                with self._changed:
                    self._await_turn(name)
                results[name] = ("ok", action())
            except Exception as e:  # noqa: BLE001 - the test looks at the outcome
                results[name] = ("error", e)
            finally:
                with self._changed:
                    self._done.add(name)
                    if self._current == name:
                        self._next()
                    self._changed.notify_all()

        threads = [threading.Thread(target=body, args=item, daemon=True) for item in actors.items()]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=120)
            assert not thread.is_alive(), f"stuck: {self.trace}"
        return results


def two_switches(first, second, first_steps, second_steps):
    """`first` runs i operations, `second` runs j, then both finish, in both orders."""
    for i in range(first_steps + 1):
        for j in range(1, second_steps + 1):
            yield [(first, i), (second, j), (first, 10**6)]
            yield [(first, i), (second, j), (first, 1), (second, 10**6)]
