# The types of the package. The generated module has them all, but it builds its
# errors and the variants of `Funds` in ways that type checkers cannot follow,
# so those are declared here. `.github/scripts/check-python-types.sh` compares
# this file with the built package.

from typing import TypeAlias

from ._native import decdn_ffi as _ffi
from ._native.decdn_ffi import (
    BlobReader as BlobReader,
    BlobReaderProtocol as BlobReaderProtocol,
    Client as Client,
    ClientConfig as ClientConfig,
    ClientProtocol as ClientProtocol,
    Download as Download,
    DownloadProtocol as DownloadProtocol,
    FileFailure as FileFailure,
    FundingListener as FundingListener,
    FundingListenerImpl as FundingListenerImpl,
    InternalError as InternalError,
    PoolReplaced as PoolReplaced,
    Progress as Progress,
    RunningLow as RunningLow,
    address_of as address_of,
)

__all__ = [
    "InternalError",
    "Funds",
    "GetError",
    "ListenerError",
    "ClientConfig",
    "FileFailure",
    "PoolReplaced",
    "Progress",
    "RunningLow",
    "address_of",
    "BlobReader",
    "BlobReaderProtocol",
    "FundingListenerImpl",
    "FundingListener",
    "Download",
    "DownloadProtocol",
    "Client",
    "ClientProtocol",
]

class Funds(_ffi.Funds):
    CAPABILITY: TypeAlias = _Capability
    OWN: TypeAlias = _Own

class _Capability(Funds):
    token: str
    def __init__(self, token: str) -> None: ...

class _Own(Funds):
    def __init__(self) -> None: ...

class GetError(Exception):
    Cancelled: TypeAlias = _Cancelled
    InvalidArgument: TypeAlias = _InvalidArgument
    KeyInUse: TypeAlias = _KeyInUse
    Busy: TypeAlias = _Busy
    NewCapability: TypeAlias = _NewCapability
    PublisherPool: TypeAlias = _PublisherPool
    OwnFunds: TypeAlias = _OwnFunds
    PriceLimit: TypeAlias = _PriceLimit
    NoProgress: TypeAlias = _NoProgress
    DepositUnconfirmed: TypeAlias = _DepositUnconfirmed
    Files: TypeAlias = _Files
    Other: TypeAlias = _Other

class _Cancelled(GetError):
    def __init__(self) -> None: ...

class _InvalidArgument(GetError):
    reason: str
    def __init__(self, reason: str) -> None: ...

class _KeyInUse(GetError):
    def __init__(self) -> None: ...

class _Busy(GetError):
    def __init__(self) -> None: ...

class _NewCapability(GetError):
    reason: str
    def __init__(self, reason: str) -> None: ...

class _PublisherPool(GetError):
    reason: str
    def __init__(self, reason: str) -> None: ...

class _OwnFunds(GetError):
    reason: str
    def __init__(self, reason: str) -> None: ...

class _PriceLimit(GetError):
    reason: str
    lowest_quote: int
    limit: int
    def __init__(self, reason: str, lowest_quote: int, limit: int) -> None: ...

class _NoProgress(GetError):
    reason: str
    def __init__(self, reason: str) -> None: ...

class _DepositUnconfirmed(GetError):
    reason: str
    def __init__(self, reason: str) -> None: ...

class _Files(GetError):
    files: list[FileFailure]
    def __init__(self, files: list[FileFailure]) -> None: ...

class _Other(GetError):
    reason: str
    def __init__(self, reason: str) -> None: ...

class ListenerError(Exception):
    Failed: TypeAlias = _Failed

class _Failed(ListenerError):
    reason: str
    def __init__(self, reason: str) -> None: ...
