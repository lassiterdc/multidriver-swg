"""Equivalence test of the legacy unit `_b6_simulate_from_vincop.py:490-492,549-555` owned by combined-event-identification.

The test runs the unit's lift (the stored legacy text with declared bindings, on committed synthetic fixtures), asks the
owning system's registered callable for the same output, and compares the two. No callable is registered yet, so the
test fails at its comparison against a placeholder lying outside its licence. The licence is a literal: floating-point
data compares at a relative tolerance of one part in a billion, with everything else (labels, counts) exact. The
registered callable is called as `callable(part, inputs)`.

The simulation cell of lines 489-596 is shared by three systems (DQ-3, option 2), and this system owns the part that
sets the two event thresholds from the observed events and labels each real-space draw as a surge, rain and compound
event against them. The unit's second range is cut mid-loop, so the lift is the adapted form: one line heads the loop
over the real-space draws of each event type, which the draw cell of dependence-modelling leaves and the fixture holds.
The unit holds no draw, so the lift declares `none` and the test compares the two thresholds and, for each event type,
the three label columns exactly. The unit has no callee and reaches no register stop marker, and no register entry
lies in its ranges, so no ruling is recorded.
"""

import pytest

from tests.correspondence import compare
from tests.equivalence import _support


@pytest.mark.equivalence(unit="_b6_simulate_from_vincop.py:490-492,549-555", system="combined-event-identification")
def test_the_thresholds_and_event_labels_are_the_same(new_side, request):
    """Equivalence of the surge and rain thresholds and the compound, rain and surge label columns of each event type."""
    _support.check(request, new_side, compare.Tolerance(rtol=1e-9, atol=0.0))
