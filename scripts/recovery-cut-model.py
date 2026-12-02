"""Exhaustive oracle for the v1 multi-group cut witness (Python 3)."""
from itertools import permutations, product


def explore():
    certified = rejected = 0
    # A and B have causal protocol transitions; private writes p/q can fall
    # anywhere. Sample s/t at either side of the send and receive. The outer
    # observations bracket both samples. No leader or proposal clock enters.
    for order in permutations('ABpqst'):
        pos = order.index
        if pos('A') > pos('B'):
            continue
        for low, high in product(range(min(pos('s'), pos('t')) + 1),
                                 range(max(pos('s'), pos('t')) + 1, 7)):
            interval = order[low:high]
            a = any(c in interval for c in 'Ap')
            b = any(c in interval for c in 'Bq')
            certified_cut = not (a and b) or not any(c in interval for c in 'AB')
            if certified_cut:
                certified += 1
                assert pos('A') < pos('s') or pos('B') > pos('t'), order
            else:
                rejected += 1
    assert certified and rejected
    return certified, rejected


if __name__ == '__main__':
    print('certified=%d deferred=%d' % explore())
