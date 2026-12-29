"""Estimate time to the next observed external NPU process from idle samples."""
import contextlib
import functools
import math
import sqlite3


HISTORY_DAYS = 7
START_SPACING_SECONDS = 300
MIN_KNOWN_OUTCOMES = 12
DAY_SECONDS = 86400


@functools.lru_cache(maxsize=2)
def read_trials(database, end_tick, period):
    """Follow sampled idle starts until an occupied sample or right censoring."""
    spacing = START_SPACING_SECONDS // period
    first_tick = end_tick - HISTORY_DAYS * DAY_SECONDS // period
    trials, next_sample = {}, {}
    with contextlib.closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
        rows = db.execute("""
            SELECT tick, host, busy_cards, reserved, eligible, external_busy FROM observations
            WHERE tick > ? AND tick <= ? ORDER BY tick DESC
        """, (first_tick, end_tick))
        for tick, host, busy, reserved, eligible, external in rows:
            if busy is None:
                next_sample.pop(host, None)
                continue
            if external is None:
                external = int(bool(busy) and not reserved)
            if external:
                next_sample[host] = (tick, tick, True)
                continue
            if reserved or (busy == 0 and not eligible):
                next_sample.pop(host, None)
                continue
            if busy > 0:
                next_sample.pop(host, None)
                continue

            next_tick, stop, event = next_sample.get(host, (tick, tick, False))
            if next_tick != tick + 1:
                stop, event = tick, False
            next_sample[host] = (tick, stop, event)
            if tick % spacing == 0 and stop > tick:
                trials.setdefault(host, []).append((tick * period, (stop - tick) * period, event))
    return trials


def conflict_probability(trials, start, duration):
    """Weighted Kaplan–Meier estimate. Missing outcomes never count as survival."""
    known = sum(elapsed >= duration or event for _, elapsed, event in trials)
    if known < MIN_KNOWN_OUTCOMES:
        return dict(probability=None, known_outcomes=known, reason="insufficient_samples")

    groups = {}
    for observed_start, elapsed, event in trials:
        age = start - observed_start
        offset = age % DAY_SECONDS
        clock_distance = min(offset, DAY_SECONDS - offset)
        weight = 2 ** (-age / (2 * DAY_SECONDS) - clock_distance / (3 * 3600))
        ended = groups.setdefault(elapsed, [0.0, 0.0])
        ended[int(event)] += weight

    at_risk = sum(censored + occupied for censored, occupied in groups.values())
    survival = 1.0
    for elapsed, (censored, occupied) in sorted(groups.items()):
        if elapsed > duration:
            break
        if occupied and at_risk > 0:
            survival *= max(0.0, 1 - occupied / at_risk)
        at_risk -= censored + occupied

    # Beyond the last observation the remaining survival probability is unknown.
    probability = None if duration > max(groups) and survival > 1e-12 else 1 - survival
    reason = "ok" if probability is not None else "beyond_observed_horizon"
    return dict(probability=probability, known_outcomes=known, reason=reason)


def forecast(database, generation, period, hosts, minutes):
    spacing = START_SPACING_SECONDS // period
    end_tick = (generation // spacing) * spacing
    trials = read_trials(database, end_tick, period)
    start = generation * period
    return {host: conflict_probability(trials.get(host, ()), start, minutes * 60)
            for host in hosts}
