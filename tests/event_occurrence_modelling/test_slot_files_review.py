"""Reviewer's tests of the slot, pool and rejected-draw files. Every value below is invented."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from multidriver_swg.event_occurrence_modelling import (
    RejectedDraws,
    SlotFileError,
    read_rejected_draws,
    read_slot_table,
    write_rejected_draws,
)


def test_rejected_draws_holding_an_invalid_vector_read_back_equal(tmp_path):
    """An invalid draw is a rejected vector whose invalid coordinate is NaN, as `to_real_space` leaves it.

    Class: round trip of every kind of rejected vector (of another type, partly invalid, wholly invalid).
    Killed by: refusing or dropping a rejected vector because it is invalid.
    """
    vectors = pd.DataFrame({"peak": [3.0, np.nan, np.nan], "lag": [0.4, 0.5, np.nan]})
    path = tmp_path / "rejected_draws.json"
    write_rejected_draws({"rain": RejectedDraws("rain", 5, 2, 1, vectors)}, path)
    read = read_rejected_draws(path)["rain"]
    assert (read.drawn, read.invalid, read.other_type) == (5, 2, 1)
    assert read.vectors.equals(vectors)


def test_a_file_that_is_not_utf8_text_is_refused_by_the_reader(tmp_path):
    """Bytes that are not UTF-8 are a malformed file, refused with the reader's own error.

    Class: the file form. Killed by: letting the decoding error pass the reader.
    """
    path = tmp_path / "event_slots.json"
    path.write_bytes(b"\xff\xfe\x00")
    with pytest.raises(SlotFileError, match="event_slots"):
        read_slot_table(path)
