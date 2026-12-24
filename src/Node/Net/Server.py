# pypurs: raw
import asyncio
import sys


def _pending_tasks():
    s = sys.modules.get("_pypurs_pending_tasks")
    if s is None:
        s = set()
        sys.modules["_pypurs_pending_tasks"] = s
    return s


def _track(task):
    pending = _pending_tasks()
    pending.add(task)
    task.add_done_callback(pending.discard)
    return task


def _addr_family(addr_str):
    if addr_str and ":" in addr_str:
        return "IPv6"
    return "IPv4"


_SERVER_CLS_CACHE = [None]


def _get_server_cls():
    if _SERVER_CLS_CACHE[0] is not None:
        return _SERVER_CLS_CACHE[0]
    base = sys.modules["_pypurs_event_emitter_cls"]

    class _PyNetServer(base):
        def __init__(self, opts=None):
            super().__init__()
            self._opts = opts or {}
            self._server = None
            self._serve_task = None
            self._ipc_path = None
            self._connections: set = set()
            self._ssl_ctx = None
            self.listening = False
            self.maxConnections = 0

        def _on_client_connected(self, reader, writer):
            get_sock = sys.modules.get("_pypurs_get_net_socket_cls")
            if get_sock is None:
                writer.close()
                return
            sock = get_sock()(self._opts, reader=None, writer=writer)
            sock._reader = reader
            sock.pending = False
            self._connections.add(sock)
            sock.once("close", lambda _err=False: self._connections.discard(sock))
            self.emit("connection", sock)
            sock._start_reader()

        def listen(self, opts):
            opts = opts or {}
            loop = asyncio.get_running_loop()

            async def _start():
                await asyncio.sleep(0)
                try:
                    if "path" in opts:
                        self._ipc_path = opts["path"]
                        self._server = await asyncio.start_unix_server(
                            self._on_client_connected, path=opts["path"], ssl=self._ssl_ctx
                        )
                    else:
                        host = opts.get("host", "127.0.0.1")
                        port = int(opts.get("port", 0))
                        self._server = await asyncio.start_server(
                            self._on_client_connected,
                            host=host,
                            port=port,
                            ssl=self._ssl_ctx,
                            reuse_address=True,
                        )
                    self.listening = True
                    self.emit("listening")
                    try:
                        await self._server.serve_forever()
                    except asyncio.CancelledError:
                        pass
                except Exception as exc:
                    self.listening = False
                    if self.listenerCount("error") > 0:
                        self.emit("error", exc)

            self._serve_task = _track(loop.create_task(_start()))
            return self

        def address(self):
            if self._server is None:
                return None
            if self._ipc_path is not None:
                return self._ipc_path
            socks = self._server.sockets
            if not socks:
                return None
            sn = socks[0].getsockname()
            if isinstance(sn, tuple) and len(sn) >= 2:
                return {
                    "address": str(sn[0]),
                    "port": int(sn[1]),
                    "family": _addr_family(str(sn[0])),
                }
            return None

        def close(self):
            self.listening = False
            if self._server is not None:
                self._server.close()
                self._server = None
            if self._serve_task is not None:
                _pending_tasks().discard(self._serve_task)
                if not self._serve_task.done():
                    self._serve_task.cancel()
                self._serve_task = None
            self.emit("close")
            return self

        def getConnections(self, cb):
            cb(None, len(self._connections))

        def ref(self):
            return self

        def unref(self):
            return self

    _SERVER_CLS_CACHE[0] = _PyNetServer
    return _PyNetServer


sys.modules["_pypurs_get_net_server_cls"] = _get_server_cls


def newServerImpl():
    return _get_server_cls()()


def newServerOptionsImpl(o):
    return _get_server_cls()(o)


def addressTcpImpl(s):
    return s.address()


def addressIpcImpl(s):
    return s.address()


def closeImpl(s):
    return s.close()


def getConnectionsImpl(s, cb):
    s.getConnections(cb)


def listenImpl(s, o):
    return s.listen(o)


def listeningImpl(s):
    return bool(s.listening)


def maxConnectionsImpl(s):
    return int(s.maxConnections)


def refImpl(s):
    return s.ref()


def unrefImpl(s):
    return s.unref()
