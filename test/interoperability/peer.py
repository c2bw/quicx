"""Independent verified peer for both directions of the interop test."""
import asyncio
import sys
from aioquic.asyncio import QuicConnectionProtocol, connect, serve
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.events import DatagramFrameReceived, StreamDataReceived


class Peer(QuicConnectionProtocol):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.datagrams = asyncio.Queue()

    def quic_event_received(self, event):
        if isinstance(event, DatagramFrameReceived):
            if self._quic.configuration.is_client:
                self.datagrams.put_nowait(event.data)
            else:
                self._quic.send_datagram_frame(event.data)
        elif isinstance(event, StreamDataReceived) and not self._quic.configuration.is_client:
            self._quic.send_stream_data(event.stream_id, event.data, event.end_stream)
        else:
            super().quic_event_received(event)


async def main(role, directory, port):
    config = QuicConfiguration(is_client=role == "client", alpn_protocols=["echo/1"],
                               max_datagram_frame_size=65536)
    if role == "server":
        config.load_cert_chain(directory + "/cert.pem", directory + "/key.pem")
        server = await serve("127.0.0.1", 0, configuration=config, create_protocol=Peer)
        print(server._transport.get_extra_info("sockname")[1], flush=True)
        await asyncio.to_thread(sys.stdin.readline)
        server.close()
        return
    config.load_verify_locations(directory + "/ca.pem")
    config.server_name = "localhost"
    async with connect("127.0.0.1", int(port), configuration=config, create_protocol=Peer) as peer:
        reader, writer = await peer.create_stream()
        writer.write(b"hello\x00")
        writer.write_eof()
        assert await reader.read() == b"hello\x00"
        peer._quic.send_datagram_frame(b"dgram")
        peer.transmit()
        assert await peer.datagrams.get() == b"dgram"
        print("passed", flush=True)


asyncio.run(asyncio.wait_for(main(*sys.argv[1:]), 15))
