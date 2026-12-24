# pypurs: raw
import asyncio
import socket as _socket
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


_SOCKET_CLS_CACHE = [None]


def _get_socket_cls():
    if _SOCKET_CLS_CACHE[0] is not None:
        return _SOCKET_CLS_CACHE[0]
    base = sys.modules.get("_pypurs_stream_cls")
    if base is None:
        from _ps import f_Node__Stream as _fs  # type: ignore

        base = _fs._PyStream

    class _PyNetSocket(base):
        def __init__(self, opts=None, reader=None, writer=None):
            opts = opts or {}
            super().__init__(
                on_write=self._net_write,
                on_end=self._net_end,
                allow_half_open=bool(opts.get("allowHalfOpen", False)),
            )
            self._reader = reader
            self._writer = writer
            self._read_task = None
            self._connect_task = None
            self.bytesRead = 0
            self.bytesWritten = 0
            self.connecting = False
            self.pending = writer is None
            self.timeout = None
            self._had_error = False
            self._close_emitted = False
            self._write_queue: list[bytes] = []
            self._ended_pending = False
            if reader is not None and writer is not None:
                self._start_reader()

        def _net_write(self, _st, raw: bytes):
            self.bytesWritten += len(raw)
            if self._writer is None:
                self._write_queue.append(raw)
                return
            try:
                self._writer.write(raw)
            except Exception as exc:
                self._had_error = True
                self.errored = exc
                if self.listenerCount("error") > 0:
                    self.emit("error", exc)

        def _net_end(self, _st):
            if self._writer is None:
                self._ended_pending = True
                return
            try:
                if self._writer.can_write_eof():
                    self._writer.write_eof()
                else:
                    self._writer.close()
            except Exception:
                try:
                    self._writer.close()
                except Exception:
                    pass

        def _emit_close_once(self):
            if not self._close_emitted:
                self._close_emitted = True
                self.closed = True
                self.emit("close", self._had_error)

        def _start_reader(self):
            loop = asyncio.get_running_loop()

            async def _loop():
                try:
                    while not self.destroyed:
                        if self.timeout is not None and self.timeout > 0:
                            try:
                                data = await asyncio.wait_for(
                                    self._reader.read(65536), timeout=self.timeout / 1000.0
                                )
                            except TimeoutError:
                                self.emit("timeout")
                                continue
                        else:
                            data = await self._reader.read(65536)
                        if not data:
                            break
                        self.bytesRead += len(data)
                        self.push_bytes(data)
                except asyncio.CancelledError:
                    pass
                except Exception as exc:
                    self._had_error = True
                    self.errored = exc
                    if self.listenerCount("error") > 0:
                        self.emit("error", exc)
                finally:
                    self.push_bytes(None)
                    if self._writer is not None:
                        try:
                            self._writer.close()
                        except Exception:
                            pass
                    self._emit_close_once()

            self._read_task = _track(loop.create_task(_loop()))

        def connect(self, opts_or_path):
            self.connecting = True
            self.pending = True
            loop = asyncio.get_running_loop()

            async def _do_connect():
                await asyncio.sleep(0)
                try:
                    if isinstance(opts_or_path, str):
                        reader, writer = await asyncio.open_unix_connection(opts_or_path)
                    elif isinstance(opts_or_path, dict) and "path" in opts_or_path:
                        reader, writer = await asyncio.open_unix_connection(opts_or_path["path"])
                    else:
                        host = (opts_or_path or {}).get("host", "127.0.0.1")
                        port = int((opts_or_path or {}).get("port", 0))
                        try:
                            ip = _socket.gethostbyname(host)
                            fam = 6 if ":" in ip else 4
                            self.emit("lookup", None, ip, fam, host)
                        except Exception:
                            pass
                        reader, writer = await asyncio.open_connection(host, port)
                    self._reader = reader
                    self._writer = writer
                    self.connecting = False
                    self.pending = False
                    for chunk in self._write_queue:
                        writer.write(chunk)
                    self._write_queue.clear()
                    if self._ended_pending:
                        self._ended_pending = False
                        if writer.can_write_eof():
                            writer.write_eof()
                        else:
                            writer.close()
                    self.emit("connect")
                    self.emit("ready")
                    self._start_reader()
                except Exception as exc:
                    self.connecting = False
                    self._had_error = True
                    self.errored = exc
                    if self.listenerCount("error") > 0:
                        self.emit("error", exc)
                    self._emit_close_once()

            self._connect_task = _track(loop.create_task(_do_connect()))
            return self

        def destroy(self, err=None):
            if err is not None:
                self._had_error = True
            self.destroyed = True
            self.readable = False
            self.writeable = False
            self.writable = False
            if err is not None:
                self.errored = err
                if self.listenerCount("error") > 0:
                    self.emit("error", err)
            if self._read_task is not None and not self._read_task.done():
                self._read_task.cancel()
            if self._writer is not None:
                try:
                    self._writer.close()
                except Exception:
                    pass
            self._emit_close_once()
            return self

        def destroySoon(self):
            self.end()

        def resetAndDestroy(self):
            return self.destroy()

        def _sock_info(self, key):
            if self._writer is None:
                return None
            try:
                return self._writer.get_extra_info(key)
            except Exception:
                return None

        def address(self):
            info = self._sock_info("sockname")
            if isinstance(info, tuple) and len(info) >= 2:
                return {
                    "address": str(info[0]),
                    "port": int(info[1]),
                    "family": _addr_family(str(info[0])),
                }
            return {"address": "127.0.0.1", "port": 0, "family": "IPv4"}

        @property
        def localAddress(self):
            info = self._sock_info("sockname")
            return str(info[0]) if isinstance(info, tuple) and len(info) >= 1 else None

        @property
        def localPort(self):
            info = self._sock_info("sockname")
            return int(info[1]) if isinstance(info, tuple) and len(info) >= 2 else None

        @property
        def localFamily(self):
            addr = self.localAddress
            return _addr_family(addr) if addr is not None else None

        @property
        def remoteAddress(self):
            info = self._sock_info("peername")
            return str(info[0]) if isinstance(info, tuple) and len(info) >= 1 else None

        @property
        def remotePort(self):
            info = self._sock_info("peername")
            return int(info[1]) if isinstance(info, tuple) and len(info) >= 2 else None

        @property
        def remoteFamily(self):
            addr = self.remoteAddress
            return _addr_family(addr) if addr is not None else None

        def setKeepAlive(self, enable=False, _delay=0):
            sock = self._sock_info("socket")
            if sock is not None:
                try:
                    sock.setsockopt(_socket.SOL_SOCKET, _socket.SO_KEEPALIVE, 1 if enable else 0)
                except OSError:
                    pass
            return self

        def setNoDelay(self, no_delay=True):
            sock = self._sock_info("socket")
            if sock is not None:
                try:
                    sock.setsockopt(_socket.IPPROTO_TCP, _socket.TCP_NODELAY, 1 if no_delay else 0)
                except OSError:
                    pass
            return self

        def setTimeout(self, msecs):
            self.timeout = int(msecs) if msecs else None
            return self

        def ref(self):
            return self

        def unref(self):
            return self

        def unRef(self):
            return self

        @property
        def readyState(self):
            if self.connecting:
                return "opening"
            if self.destroyed or self.closed:
                return "closed"
            if self.readable and self.writeable:
                return "open"
            if self.readable:
                return "readOnly"
            if self.writeable:
                return "writeOnly"
            return "closed"

    _SOCKET_CLS_CACHE[0] = _PyNetSocket
    return _PyNetSocket


sys.modules["_pypurs_get_net_socket_cls"] = _get_socket_cls


def newImpl(o):
    return _get_socket_cls()(o)


def addressImpl(s):
    return s.address()


def bytesReadImpl(s):
    return int(s.bytesRead)


def bytesWrittenImpl(s):
    return int(s.bytesWritten)


def createConnectionImpl(o):
    sock = _get_socket_cls()(o)
    sock.connect(o)
    return sock


def connectTcpImpl(s, o):
    return s.connect(o)


def connectIpcImpl(s, p):
    return s.connect(p)


def connectingImpl(s):
    return bool(s.connecting)


def destroySoonImpl(s):
    s.destroySoon()


def localAddressImpl(s):
    return s.localAddress


def localPortImpl(s):
    return s.localPort


def localFamilyImpl(s):
    return s.localFamily


def pendingImpl(s):
    return bool(s.pending)


def refImpl(s):
    return s.ref()


def remoteAddressImpl(s):
    return s.remoteAddress


def remotePortImpl(s):
    return s.remotePort


def remoteFamilyImpl(s):
    return s.remoteFamily


def resetAndDestroyImpl(s):
    return s.resetAndDestroy()


def setKeepAliveImpl(s):
    return s.setKeepAlive()


def setKeepAliveBooleanImpl(s, b):
    return s.setKeepAlive(b)


def setKeepAliveInitialDelayImpl(s, d):
    return s.setKeepAlive(True, d)


def setKeepAliveAllImpl(s, b, d):
    return s.setKeepAlive(b, d)


def setNoDelayImpl(s):
    return s.setNoDelay()


def setNoDelayBooleanImpl(s, b):
    return s.setNoDelay(b)


def setTimeoutImpl(s, msecs):
    return s.setTimeout(msecs)


def timeoutImpl(s):
    return s.timeout


def unrefImpl(s):
    return s.unref()


def readyStateImpl(s):
    return s.readyState
