"""Fault-injection harness for webhook delivery and durable-execution systems.

The harness sends signed webhooks to the system under test, records which ones the system
acknowledged, and counts what reaches a receiver it runs itself. It injects real faults into
the system's real processes, then compares the two lists. It reads none of the system's own
tables to decide what was lost or duplicated, so the same method applies to any system with
an adapter in ``harness.systems``.
"""
