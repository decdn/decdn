"""Download and stream `decdn:` URIs, and pay the nodes that serve them.

`Client.open` opens a client, `Client.get` downloads to files, and
`Client.stream` reads at any offset. `Funds` says whose money pays.
"""

from ._native.decdn_ffi import *  # noqa: F403
from ._native.decdn_ffi import __all__ as __all__
