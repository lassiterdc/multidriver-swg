"""The Gaussian kernel density curve of a figure, computed in numpy.

`density_curve` gives the grid and the density that `seaborn.kdeplot` draws for a one-dimensional sample with Scott's
bandwidth times `bw_adjust`, a grid of `gridsize` points reaching `cut` bandwidths past the sample. It performs
scipy's `gaussian_kde` arithmetic in the same order (the bandwidth from the weighted covariance, one kernel added to
the density per observation, in sample order), so the figure needs neither seaborn nor `scipy.stats`. Smoothing the
observations fits no model and draws nothing.
"""

from __future__ import annotations

import math

import numpy as np


def density_curve(
    values: object, bw_adjust: float, *, gridsize: int = 200, cut: float = 3.0
) -> tuple[np.ndarray, np.ndarray] | None:
    """The grid and the kernel density of `values`, or None where the sample has no spread and so no curve.

    `values` is taken in the order given; missing values are left out.
    """
    sample = np.asarray(values, dtype=float)
    sample = sample[~np.isnan(sample)]
    if sample.size < 2 or np.ptp(sample) == 0.0:
        return None
    weights = np.full(sample.size, 1.0 / sample.size)
    factor = np.power(1.0 / np.dot(weights, weights), -1.0 / 5.0) * bw_adjust
    variance = np.atleast_2d(np.cov(sample, bias=False, aweights=weights))[0, 0]
    bandwidth = np.sqrt(variance * factor**2)
    grid = np.linspace(sample.min() - bandwidth * cut, sample.max() + bandwidth * cut, gridsize)
    scale = np.sqrt(variance) * factor
    # Scaled by the reciprocal, which is how scipy's triangular solve whitens a one-dimensional sample to the bit.
    whiten = 1.0 / scale
    scaled_grid = grid * whiten
    norm = math.pow(2 * math.pi, -0.5) / scale
    density = np.zeros(gridsize)
    for point, weight in zip(sample * whiten, weights, strict=True):
        # `math.exp` is the C library's exponential, which scipy's compiled kernel calls; numpy's differs by an ulp.
        exponents = -((point - scaled_grid) ** 2) / 2
        density += weight * (np.fromiter(map(math.exp, exponents.tolist()), float, gridsize) * norm)
    return grid, density


__all__ = ["density_curve"]
