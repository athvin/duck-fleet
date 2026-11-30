"""Registered order and single-host accounting for matched dbt trials."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Block:
    number: int
    stratum: str
    project: str
    threads: int
    first: str

    @property
    def policies(self):
        second = "on-demand" if self.first == "jit" else "jit"
        return self.first, second


# Registered before any paired build on the project board, seed 20261130.
BLOCKS = (
    Block(1, "parent-releases-host", "orders", 1, "jit"),
    Block(2, "fan-four", "sensors", 4, "on-demand"),
    Block(3, "fan-one", "sensors", 1, "jit"),
    Block(4, "chain-with-spare", "orders", 1, "jit"),
    Block(5, "cold-start", "orders", 1, "on-demand"),
    Block(6, "parent-releases-host", "orders", 1, "on-demand"),
    Block(7, "cold-start", "orders", 1, "jit"),
    Block(8, "fan-four", "sensors", 4, "jit"),
    Block(9, "chain-with-spare", "orders", 1, "on-demand"),
    Block(10, "fan-one", "sensors", 1, "on-demand"),
)


def block(number):
    if number < 1 or number > len(BLOCKS):
        raise ValueError("block outside the registered pilot")
    return BLOCKS[number - 1]
