"""The decision views' figures, drawn as SVG text so a view directory holds them as plain files.

Each module of this package draws one row's figure and holds that row's renderer, which a judgement row names in its
`renderer` field and the view engine resolves when the row's body runs. The package re-exports the three names every
caller outside it uses and nothing else, so a lane adds a module and this file is not edited again.
"""

from multidriver_swg.interactive_decision_support.figure_names import FIGURE_SUFFIX, figure_name
from multidriver_swg.interactive_decision_support.figures.statistic_pair import statistic_pair

__all__ = ["FIGURE_SUFFIX", "figure_name", "statistic_pair"]
