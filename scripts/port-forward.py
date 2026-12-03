#!/usr/bin/env python3
"""TCP forwarder: listens on <listen_port> and forwards to <host>:<target_port>.

The reference stack keeps the original on 8080 (its compose contract). The reconrder and the
front door need it to answer on a port they choose, so the harness gives them a forwarder.
"""
import asyncio
import sys


async def pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    except (ConnectionResetError, BrokenPipeError):
        pass
    finally:
        writer.close()


async def handle(client_reader, client_writer, host, port):
    server_reader, server_writer = await asyncio.open_connection(host, port)
    await asyncio.gather(
        pipe(client_reader, server_writer),
        pipe(server_reader, client_writer),
    )


async def main(listen_port: int, host: str, target_port: int) -> None:
    server = await asyncio.start_server(
        lambda r, w: handle(r, w, host, target_port), "127.0.0.1", listen_port
    )
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    listen, target_host, target = int(sys.argv[1]), sys.argv[2], int(sys.argv[3])
    asyncio.run(main(listen, target_host, target))
