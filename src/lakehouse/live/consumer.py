"""Read, match, save, and look for missing trades. Does not import Kafka, so tests can fake it."""

from lakehouse.live.matcher import Matcher


def check_once(log, store, matcher: Matcher) -> int:
    """One round. Returns how many messages were read.

    The order matters. We take the time first, then see where the topics end, then read up to
    there. So everything that arrived up to that time has been read before we call a trade
    missing. A trade that arrives during the round has a later time and is judged by it.
    """
    now = log.time()
    ends = log.ends()
    count = 0
    for batch in log.read_to(ends):
        with store.transaction():
            for message in batch:
                matcher.receive(*message)
        count += len(batch)
    with store.transaction():
        matcher.check_missing(now)
    return count
