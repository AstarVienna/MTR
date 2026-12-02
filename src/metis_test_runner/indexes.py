"""Pip indexes used by the Install and Archive tabs."""

PYCPL_INDEX = "https://ivh.github.io/pycpl/simple/"
ESO_INDEX = "https://ftp.eso.org/pub/dfs/pipelines/libraries/"
# OmegaCEN channel serving metiswise and commonwise; no credentials needed (as of 2026-10-22).
ENTROPYNAUT_INDEX = "https://pip.entropynaut.com/packages/"

# None of these is on PyPI (checked 2026-12-08). pip has no per-package index and takes the
# highest version from any index, so they are installed with their own index alone, never PyPI.
#: The pipeline's packages served by PYCPL_INDEX / ESO_INDEX (canonical names).
PIPELINE_INDEX_PACKAGES = frozenset({"pycpl", "edps", "pyesorex", "adari-core"})
#: MetisWISE's own packages, served by ENTROPYNAUT_INDEX.
METISWISE_INDEX_PACKAGES = ("metiswise", "commonwise", "metis-drld", "dataserverwise")
