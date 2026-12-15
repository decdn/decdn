"""Load an installed `decdn` package, then open a client and shut it down.

wheels.yml runs this on each wheel its runner can load. It needs no network: a
client that downloads nothing dials nothing. It is not in python/, where it would
import the source beside it instead of the wheel.
"""

import asyncio
import tempfile

import decdn

NOWHERE = "http://127.0.0.1:9"
CONTRACT = "0x" + "11" * 20


async def main() -> None:
    address = decdn.address_of(bytes([7]) * 32)
    assert address == "0x4a62316623ad457F02cDC5D997deD67a383EC569", address
    with tempfile.TemporaryDirectory() as data_dir:
        client = await decdn.Client.open(
            decdn.ClientConfig(
                data_dir=data_dir,
                governance_rpc_url=NOWHERE,
                governance_chain_id=1,
                operator_registry=CONTRACT,
                payment_rpc_url=NOWHERE,
                payment_chain_id=1,
                payment_pool=CONTRACT,
            )
        )
        await client.shutdown()
    print("decdn loads, and a client opens and shuts down")


asyncio.run(main())
