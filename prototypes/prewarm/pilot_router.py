"""Keep each dbt session-open attempt attached to its own model in the disposable pilot."""

import threading
from uuid import UUID

from dbt_handoff import Handoff
from session_handoff import require


class Attempt(Handoff):
    def __init__(self, model, invocation, prepared):
        super().__init__(prepared, model)
        self.invocation = invocation
        self.status = None

    def finish_open(self, status, payload):
        super().finish_open(status, payload)
        self.status = status


class PilotRouter:
    def __init__(self, models):
        self.models = frozenset(models)
        self.invocation = None
        self.attempts = {model: [] for model in self.models}
        self.preparing = set()
        self.condition = threading.Condition()
        self.errors = []

    def announce(self, trace):
        invocation = str(UUID(trace))
        with self.condition:
            require(
                self.invocation in (None, invocation), "unexpected second invocation"
            )
            self.invocation = invocation
            self.condition.notify_all()

    def offer(self, model):
        with self.condition:
            if self.attempts[model] or model in self.preparing:
                return False
            self.preparing.add(model)
            return True

    def withdraw(self, model):
        with self.condition:
            self.preparing.discard(model)

    def opening(self, body):
        ctx = body.get("context", {}).get("dbt", {})
        model = ctx.get("node_id")
        if model not in self.models:
            return None
        with self.condition:
            require(
                self.condition.wait_for(lambda: self.invocation is not None, 10),
                "missing live schedule announcement",
            )
            attempts = self.attempts[model]
            if attempts:
                require(attempts[-1].status == 503, "duplicate or ambiguous model open")
            attempt = Attempt(model, self.invocation, model in self.preparing)
            require(attempt.recognize(body), "model or caller changed")
            if attempts:
                require(
                    attempt.run_id == attempts[-1].run_id, "retry changed model-run ID"
                )
            attempts.append(attempt)
            self.preparing.discard(model)
            return attempt

    def active(self, model):
        with self.condition:
            attempts = self.attempts[model]
            return attempts[-1] if attempts else None

    def session(self, sid):
        with self.condition:
            return next(
                (
                    a
                    for attempts in self.attempts.values()
                    for a in attempts
                    if a.sid == sid
                ),
                None,
            )

    def shutdown(self):
        with self.condition:
            for attempts in self.attempts.values():
                for attempt in attempts:
                    attempt.shutdown()
