####################################################################
# Cube3WifiSender - Cura extension + network output device plugin
#
# Merges:
# - Cube export pipeline from mirdoc/Cura-CubePrinterPlugin (Cube3Writer/CubeproWriter)
# - Cube 3 Wi-Fi send/discovery/verification logic (ported from release.py)
# - Uranium OutputDevice / OutputDevicePlugin for networked printing
#
# Sends an encrypted .cube3 generated from the current scene to a
# Cube 3 printer over Wi-Fi (control port 30304 + data port reported by printer).
####################################################################

import json
import re
import socket
import struct
import threading
import time
from io import BytesIO
from typing import List

from PyQt6.QtCore import QObject, Qt, QTimer, pyqtSignal
from PyQt6.QtWidgets import (
    QComboBox,
    QDialog,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QListWidget,
    QMessageBox,
    QProgressBar,
    QProgressDialog,
    QPushButton,
    QVBoxLayout,
    QWidget,
)

from UM.Extension import Extension
from UM.Logger import Logger
from UM.Message import Message
from UM.OutputDevice import OutputDeviceError
from UM.OutputDevice.OutputDevice import OutputDevice
from UM.OutputDevice.OutputDeviceManager import OutputDeviceManager
from UM.OutputDevice.OutputDevicePlugin import OutputDevicePlugin
from UM.PluginRegistry import PluginRegistry
from UM.Scene.Iterator.BreadthFirstIterator import BreadthFirstIterator
from UM.i18n import i18nCatalog

from cura.CuraApplication import CuraApplication

catalog = i18nCatalog("cura")

UDP_DISCOVERY_PORT = 30303
CONTROL_PORT = 30304
DEFAULT_DATA_PORT = 30305

DEFAULT_CHUNK_SIZE = 65536
MAX_CHUNK_SIZE = 131072
MIN_CHUNK_SIZE = 8192
SOCKET_BUFFER = 1024 * 1024

PREF_LAST_IP = "cube3_wifi_sender/last_printer_ip"
PREF_LAST_NAME = "cube3_wifi_sender/last_printer_name"
PREF_AUTO_CONNECT = "cube3_wifi_sender/auto_connect"
PREF_LANGUAGE = "cube3_wifi_sender/language"
PREF_LANGUAGE_SELECTED = "cube3_wifi_sender/language_selected"

_LANG = {
    "en": {
        "language_window_title": "Cube 3 Wi-Fi Sender - Language",
        "language_prompt": "Select language / Seleccione idioma:",
        "ok": "OK",
        "sent_successfully": "Sent Successfully!",
        "build_id": "Build ID: {build_id}",
        "success_title": "Success",
        "sending_title": "Sending to Cube 3",
        "preparing": "Preparing .cube3...",
        "connecting": "Connecting to printer...",
        "verifying": "Verifying file on printer...",
        "uploading": "Uploading: {pct:.1f}% ({speed_kbps:.1f} KB/s)",
        "generating": "Generating .cube3...",
        "finalizing": "Finalizing send...",
        "send_failed_title": "Cube 3 Network Send Failed",
        "menu_name": "Cube 3 Wi-Fi",
        "menu_send": "Send to Cube 3 (Wi-Fi)...",
        "dialog_title": "Send to Cube 3 (Wi-Fi)",
        "dialog_info": "Generates a .cube3 using the Cube 3 writer pipeline (CubePrinterPlugin) and sends it to a Cube 3 over Wi-Fi.",
        "printer_ip": "Printer IP:",
        "ip_placeholder": "Discover or enter IP",
        "discover": "Discover",
        "discovered": "Discovered:",
        "ready": "Ready.",
        "generate_send": "Generate && Send",
        "close": "Close",
        "invalid_ip_title": "Invalid IP",
        "invalid_ip_msg": "Enter or discover a valid printer IP address.",
        "scanning": "Scanning for Cube 3 printers...",
        "found_printers": "Found {count} printer(s).",
        "no_printers": "No printers found. Enter IP manually.",
        "discovery_failed": "Discovery failed: {error}",
    },
    "es": {
        "language_window_title": "Cube 3 Wi-Fi Sender - Idioma",
        "language_prompt": "Select language / Seleccione idioma:",
        "ok": "OK",
        "sent_successfully": "¡Enviado correctamente!",
        "build_id": "ID de compilación: {build_id}",
        "success_title": "Éxito",
        "sending_title": "Enviando a Cube 3",
        "preparing": "Preparando .cube3...",
        "connecting": "Conectando a la impresora...",
        "verifying": "Verificando archivo en la impresora...",
        "uploading": "Subiendo: {pct:.1f}% ({speed_kbps:.1f} KB/s)",
        "generating": "Generando .cube3...",
        "finalizing": "Finalizando envío...",
        "send_failed_title": "Error de envío por red Cube 3",
        "menu_name": "Cube 3 Wi-Fi",
        "menu_send": "Enviar a Cube 3 (Wi-Fi)...",
        "dialog_title": "Enviar a Cube 3 (Wi-Fi)",
        "dialog_info": "Genera un .cube3 usando el proceso de exportación de Cube 3 (CubePrinterPlugin) y lo envía a una Cube 3 por Wi-Fi.",
        "printer_ip": "IP de impresora:",
        "ip_placeholder": "Buscar o ingresar IP",
        "discover": "Buscar",
        "discovered": "Encontradas:",
        "ready": "Listo.",
        "generate_send": "Generar y enviar",
        "close": "Cerrar",
        "invalid_ip_title": "IP no válida",
        "invalid_ip_msg": "Ingrese o busque una dirección IP de impresora válida.",
        "scanning": "Buscando impresoras Cube 3...",
        "found_printers": "Se encontraron {count} impresora(s).",
        "no_printers": "No se encontraron impresoras. Ingrese la IP manualmente.",
        "discovery_failed": "Error al buscar: {error}",
    },
}


def recv_json(sock, max_wait: float = 2.0):
    """Read until at least one null-terminated JSON message arrives or deadline expires."""
    buf = b""
    deadline = time.time() + max_wait
    while time.time() < deadline:
        remaining = max(0.05, deadline - time.time())
        try:
            sock.settimeout(remaining)
            chunk = sock.recv(4096)
            if not chunk:
                break
            buf += chunk
            if b"\x00" in buf:
                break
        except socket.timeout:
            break
        except OSError:
            break

    messages = []
    for raw in buf.split(b"\x00"):
        raw = raw.strip()
        if raw.startswith(b"{"):
            try:
                messages.append(json.loads(raw.decode("utf-8", errors="ignore")))
            except json.JSONDecodeError:
                pass
    return messages


def send_json(sock, obj):
    payload = json.dumps(obj, separators=(",", ":")).encode("utf-8") + b"\x00"
    sock.sendall(payload)


def _get_local_ips_and_broadcasts():
    local_ips = set()
    broadcasts = {"255.255.255.255", "<broadcast>"}
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("8.8.8.8", 80))
            primary_ip = s.getsockname()[0]
            if primary_ip and not primary_ip.startswith("127."):
                local_ips.add(primary_ip)
    except Exception:
        pass

    try:
        hostname = socket.gethostname()
        for info in socket.getaddrinfo(hostname, None, socket.AF_INET):
            ip = info[4][0]
            if ip and not ip.startswith("127."):
                local_ips.add(ip)
    except Exception:
        pass

    for ip in local_ips:
        parts = ip.split(".")
        if len(parts) == 4:
            broadcasts.add(f"{parts[0]}.{parts[1]}.{parts[2]}.255")

    return sorted(local_ips), sorted(broadcasts)


def discover_cube3_printers(timeout_s=2.5, log=None):
    states = {
        0: "Ready", 1: "Busy", 2: "Warming", 3: "Printing",
        4: "Paused", 5: "Cooling", 12: "Receiving"
    }
    found_ips = set()
    local_ips, broadcasts = _get_local_ips_and_broadcasts()
    bind_ips = [""] + local_ips

    probes = [
        b"Discovery: Who is out there?\r\n",
        b'{"header":{"msg_type":1,"msg_method":1,"version":1},"payload":{}}\x00',
    ]

    sockets: List[socket.socket] = []
    try:
        for bip in bind_ips:
            try:
                s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
                s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                s.bind((bip, 0))
                s.setblocking(False)
                sockets.append(s)
            except Exception:
                pass

        for _ in range(2):
            for s in sockets:
                for probe in probes:
                    for target in broadcasts:
                        try:
                            s.sendto(probe, (target, UDP_DISCOVERY_PORT))
                        except Exception:
                            pass
            time.sleep(0.1)

        deadline = time.time() + timeout_s
        while time.time() < deadline:
            got_packet = False
            for s in sockets:
                while True:
                    try:
                        _, addr = s.recvfrom(4096)
                        if addr and addr[0] and addr[0] not in local_ips:
                            found_ips.add(addr[0])
                            got_packet = True
                    except (BlockingIOError, InterruptedError):
                        break
                    except Exception:
                        break
            if not got_packet:
                time.sleep(0.05)
    except Exception as e:
        if log:
            log(f"Discovery error: {e}")
    finally:
        for s in sockets:
            try:
                s.close()
            except Exception:
                pass

    printers = []
    for ip in sorted(found_ips):
        name, st_str = "Cube 3", "Online"
        s = None
        try:
            s = socket.create_connection((ip, CONTROL_PORT), timeout=2.0)
            send_json(s, {"header": {"msg_type": 1, "msg_method": 15, "version": 1}, "payload": {}})
            send_json(s, {"header": {"msg_type": 1, "msg_method": 19, "version": 1}, "payload": {}})
            time.sleep(0.25)
            msgs = recv_json(s, max_wait=1.5)
            for m in msgs:
                hdr = m.get("header", {})
                p = m.get("payload", {})
                if hdr.get("msg_type") == 2 and hdr.get("msg_method") == 15:
                    name = p.get("device_name", name)
                elif hdr.get("msg_type") == 2 and hdr.get("msg_method") == 19:
                    st = p.get("device_state")
                    if st is not None:
                        st_str = states.get(st, f"State {st}")
        except Exception:
            st_str = "Busy / Unreachable"
        finally:
            if s:
                try:
                    s.close()
                except Exception:
                    pass
        printers.append({"name": name, "ip": ip, "status": st_str})
    return printers


def query_cube3_printer(ip: str, timeout_s: float = 1.5):
    """Directly query a known Cube 3 IP over TCP control port 30304."""
    states = {
        0: "Ready", 1: "Busy", 2: "Warming", 3: "Printing",
        4: "Paused", 5: "Cooling", 12: "Receiving",
    }
    s = None
    try:
        s = socket.create_connection((ip, CONTROL_PORT), timeout=timeout_s)
        send_json(s, {"header": {"msg_type": 1, "msg_method": 15, "version": 1}, "payload": {}})
        send_json(s, {"header": {"msg_type": 1, "msg_method": 19, "version": 1}, "payload": {}})
        time.sleep(0.2)
        msgs = recv_json(s, max_wait=timeout_s)
        name, st_str = "Cube 3", "Online"
        for m in msgs:
            hdr = m.get("header", {})
            p = m.get("payload", {})
            if hdr.get("msg_type") == 2 and hdr.get("msg_method") == 15:
                name = p.get("device_name", name)
            elif hdr.get("msg_type") == 2 and hdr.get("msg_method") == 19:
                st = p.get("device_state")
                if st is not None:
                    st_str = states.get(st, f"State {st}")
        return {"name": name, "ip": ip, "status": st_str}
    except Exception:
        return None
    finally:
        if s:
            try:
                s.close()
            except Exception:
                pass


def send_cube3_file(ip: str, filename: str, cube3_data: bytes, progress_cb=None, log_cb=None):
    """Send .cube3 bytes to Cube 3 using the printer's TCP control/data protocol."""
    if log_cb is None:
        log_cb = lambda *_: None
    if progress_cb is None:
        progress_cb = lambda *_: None

    if not filename.lower().endswith(".cube3"):
        filename += ".cube3"

    header = struct.pack("<Q", len(cube3_data))
    total_bytes = len(header) + len(cube3_data)
    payload = memoryview(cube3_data)

    ctrl = None
    data_sock = None
    try:
        log_cb(f"Connecting to {ip}:{CONTROL_PORT}...")
        progress_cb(0, tr("connecting"))
        ctrl = socket.create_connection((ip, CONTROL_PORT), timeout=10)
        ctrl.settimeout(10)

        send_json(ctrl, {"header": {"msg_type": 1, "msg_method": 10, "version": 1}, "payload": {}})
        send_json(ctrl, {"header": {"msg_type": 1, "msg_method": 15, "version": 1}, "payload": {}})
        time.sleep(0.3)
        recv_json(ctrl, max_wait=1.0)

        send_json(
            ctrl,
            {
                "header": {"msg_type": 1, "msg_method": 102, "version": 1},
                "payload": {"file_name": filename, "file_size": 0},
            },
        )

        data_port = DEFAULT_DATA_PORT
        port_deadline = time.time() + 10.0
        got_port = False
        while time.time() < port_deadline and not got_port:
            msgs = recv_json(ctrl, max_wait=2.0)
            for m in msgs:
                hdr = m.get("header", {})
                if hdr.get("msg_method") == 102 and hdr.get("msg_type") == 2:
                    data_port = m.get("payload", {}).get("port", DEFAULT_DATA_PORT)
                    got_port = True
                    break
        if not got_port:
            raise RuntimeError("Timed out waiting for data port from printer.")

        log_cb(f"Session ready -> Streaming to port {data_port}...")
        data_sock = socket.create_connection((ip, data_port), timeout=15)
        try:
            data_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        try:
            data_sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, SOCKET_BUFFER)
        except OSError:
            pass

        chunk_size = max(MIN_CHUNK_SIZE, min(DEFAULT_CHUNK_SIZE, MAX_CHUNK_SIZE))
        start_time = time.time()
        sent_total = 0
        last_ui = 0.0
        last_pct = -1.0

        def _report_progress(force=False):
            nonlocal last_ui, last_pct
            now = time.time()
            pct = (sent_total / max(1, total_bytes)) * 100.0
            if not force and (now - last_ui) < 0.2 and (pct - last_pct) < 1.0:
                return
            last_ui = now
            last_pct = pct
            total_elapsed = max(0.01, now - start_time)
            speed_kbps = (sent_total / 1024.0) / total_elapsed
            progress_cb(int(pct), tr("uploading", pct=pct, speed_kbps=speed_kbps))

        data_sock.sendall(header)
        sent_total += len(header)
        _report_progress(force=True)

        offset = 0
        payload_len = len(payload)
        while offset < payload_len:
            end = min(offset + chunk_size, payload_len)
            data_sock.sendall(payload[offset:end])
            n = end - offset
            offset = end
            sent_total += n
            _report_progress()

        _report_progress(force=True)
        log_cb("Upload finished. Waiting for CRC verification...")
        progress_cb(100, tr("verifying"))

        file_verified = False
        for _ in range(30):
            msgs = recv_json(ctrl, max_wait=2.0)
            if not msgs:
                send_json(ctrl, {"header": {"msg_type": 1, "msg_method": 15, "version": 1}, "payload": {}})
                continue
            for m in msgs:
                Logger.log("i", "Cube3WifiSender printer reply: %s", m)
                hdr = m.get("header", {})
                if hdr.get("msg_method") == 24:
                    if m.get("payload", {}).get("file_state") == 0:
                        file_verified = True
                    else:
                        raise RuntimeError(f"Verification failed: {m}")
            if file_verified:
                break

        data_sock.close()
        data_sock = None

        if not file_verified:
            raise RuntimeError("Timed out waiting for file verification.")

        log_cb("File verified! Sending BUILD_START...")
        progress_cb(100, tr("finalizing"))
        send_json(
            ctrl,
            {
                "header": {"msg_type": 1, "msg_method": 11, "version": 1},
                "payload": {"file_name": filename, "timestamp": ""},
            },
        )
        start_deadline = time.time() + 10.0
        while time.time() < start_deadline:
            msgs = recv_json(ctrl, max_wait=2.0)
            if not msgs:
                continue
            for m in msgs:
                Logger.log("i", "Cube3WifiSender printer reply: %s", m)
                hdr = m.get("header", {})
                if hdr.get("msg_method") == 11:
                    payload_resp = m.get("payload", {})
                    if hdr.get("msg_type") == 2 and "build_id" in payload_resp:
                        return payload_resp["build_id"]
                    raise RuntimeError(f"Start failed: {payload_resp}")
        raise RuntimeError("No BUILD_START response from printer.")
    finally:
        if data_sock:
            try:
                data_sock.close()
            except Exception:
                pass
        if ctrl:
            try:
                ctrl.close()
            except Exception:
                pass


def _center_widget_on_screen(widget):
    """Center a widget/dialog on the current screen."""
    try:
        screen = widget.screen()
        if screen is None:
            from PyQt6.QtWidgets import QApplication
            screen = QApplication.primaryScreen()
        if screen is not None:
            geo = screen.availableGeometry()
            fg = widget.frameGeometry()
            fg.moveCenter(geo.center())
            widget.move(fg.topLeft())
    except Exception:
        pass


def _pref_bool(prefs, key, default=False):
    try:
        val = prefs.getValue(key)
        if isinstance(val, bool):
            return val
        return str(val).strip().lower() in ("true", "1", "yes")
    except Exception:
        return default


def _get_language():
    prefs = CuraApplication.getInstance().getPreferences()
    prefs.addPreference(PREF_LANGUAGE, "en")
    prefs.addPreference(PREF_LANGUAGE_SELECTED, False)
    lang = (prefs.getValue(PREF_LANGUAGE) or "en").strip().lower()
    return lang if lang in _LANG else "en"


def tr(key, **kwargs):
    lang = _get_language()
    text = _LANG.get(lang, _LANG["en"]).get(key, _LANG["en"].get(key, key))
    try:
        return text.format(**kwargs)
    except Exception:
        return text


def prompt_language_selection_if_needed(parent=None):
    """Show a one-time language selector on first plugin run."""
    prefs = CuraApplication.getInstance().getPreferences()
    prefs.addPreference(PREF_LANGUAGE, "en")
    prefs.addPreference(PREF_LANGUAGE_SELECTED, False)
    if _pref_bool(prefs, PREF_LANGUAGE_SELECTED, default=False):
        return (prefs.getValue(PREF_LANGUAGE) or "en").strip().lower()

    dlg_parent = parent if isinstance(parent, QWidget) else None
    dlg = QDialog(dlg_parent)
    dlg.setWindowTitle(_LANG["en"]["language_window_title"])
    dlg.setModal(True)
    dlg.setWindowFlags(dlg.windowFlags() | Qt.WindowType.WindowStaysOnTopHint)

    layout = QVBoxLayout(dlg)
    layout.addWidget(QLabel("Select language / Seleccione idioma:"))

    combo = QComboBox()
    combo.addItem("English", "en")
    combo.addItem("Español", "es")
    layout.addWidget(combo)

    buttons = QHBoxLayout()
    buttons.addStretch(1)
    ok_btn = QPushButton("OK")
    ok_btn.clicked.connect(dlg.accept)
    ok_btn.setDefault(True)
    buttons.addWidget(ok_btn)
    buttons.addStretch(1)
    layout.addLayout(buttons)

    dlg.resize(320, 130)
    _center_widget_on_screen(dlg)
    dlg.raise_()
    dlg.activateWindow()
    dlg.exec()

    lang = combo.currentData() or "en"
    prefs.setValue(PREF_LANGUAGE, str(lang))
    prefs.setValue(PREF_LANGUAGE_SELECTED, True)
    return str(lang)


def show_sent_successfully_dialog(parent, build_id):
    """Show the 'Sent Successfully!' dialog with the build ID and an OK button."""
    if not isinstance(parent, QWidget):
        parent = None  # Cura's getMainWindow() is not a Qt widget
    dlg = QDialog(parent)
    dlg.setWindowTitle(tr("success_title"))
    dlg.setModal(True)
    dlg.setWindowFlags(dlg.windowFlags() | Qt.WindowType.WindowStaysOnTopHint)

    layout = QVBoxLayout(dlg)
    msg = QLabel(tr("sent_successfully"))
    msg.setAlignment(Qt.AlignmentFlag.AlignCenter)
    layout.addWidget(msg)

    build_label = QLabel(tr("build_id", build_id=build_id))
    build_label.setAlignment(Qt.AlignmentFlag.AlignCenter)
    build_label.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
    layout.addWidget(build_label)

    buttons = QHBoxLayout()
    buttons.addStretch(1)
    ok_btn = QPushButton(tr("ok"))
    ok_btn.clicked.connect(dlg.accept)
    ok_btn.setDefault(True)
    buttons.addWidget(ok_btn)
    buttons.addStretch(1)
    layout.addLayout(buttons)

    dlg.resize(280, 140)
    _center_widget_on_screen(dlg)
    dlg.raise_()
    dlg.activateWindow()
    dlg.exec()


class Cube3WifiSendDialog(QDialog):
    log_signal = pyqtSignal(str)
    status_signal = pyqtSignal(int, str)
    done_signal = pyqtSignal(object, object)  # (build_id, error)
    discovered_signal = pyqtSignal(object)    # printers list

    def __init__(self, parent=None, plugin=None):
        super().__init__(parent)
        self.plugin = plugin
        self.setWindowTitle(tr("dialog_title"))
        self.resize(480, 220)
        self._busy = False
        self._send_progress_dialog = None

        layout = QVBoxLayout(self)

        info = QLabel(tr("dialog_info"))
        info.setWordWrap(True)
        layout.addWidget(info)

        row = QHBoxLayout()
        row.addWidget(QLabel(tr("printer_ip")))
        self.ip_edit = QLineEdit()
        self.ip_edit.setPlaceholderText(tr("ip_placeholder"))
        row.addWidget(self.ip_edit, 1)
        self.discover_btn = QPushButton(tr("discover"))
        self.discover_btn.clicked.connect(self.on_discover)
        row.addWidget(self.discover_btn)
        layout.addLayout(row)

        row2 = QHBoxLayout()
        row2.addWidget(QLabel(tr("discovered")))
        self.printer_combo = QComboBox()
        self.printer_combo.currentIndexChanged.connect(self.on_printer_selected)
        row2.addWidget(self.printer_combo, 1)
        layout.addLayout(row2)

        self.status_label = QLabel(tr("ready"))
        layout.addWidget(self.status_label)
        self.progress = QProgressBar()
        self.progress.setRange(0, 100)
        layout.addWidget(self.progress)

        buttons = QHBoxLayout()
        buttons.addStretch(1)
        self.send_btn = QPushButton(tr("generate_send"))
        self.send_btn.clicked.connect(self.on_send)
        buttons.addWidget(self.send_btn)
        self.close_btn = QPushButton(tr("close"))
        self.close_btn.clicked.connect(self.close)
        buttons.addWidget(self.close_btn)
        layout.addLayout(buttons)

        self.log_signal.connect(self._append_log)
        self.status_signal.connect(self._set_status)
        self.done_signal.connect(self._on_done)
        self.discovered_signal.connect(self._on_discovered)

        prefs = CuraApplication.getInstance().getPreferences()
        prefs.addPreference(PREF_LAST_IP, "")
        prefs.addPreference(PREF_LAST_NAME, "Cube 3")
        prefs.addPreference(PREF_AUTO_CONNECT, True)
        saved_ip = (prefs.getValue(PREF_LAST_IP) or "").strip()
        if saved_ip:
            self.ip_edit.setText(saved_ip)

    def _append_log(self, msg):
        Logger.log("i", "Cube3WifiSender: %s", msg)
        self.status_label.setText(msg)
        if self._send_progress_dialog is not None:
            self._send_progress_dialog.setLabelText(msg)

    def _set_status(self, pct, msg):
        self.progress.setValue(int(pct))
        self.status_label.setText(msg)
        if self._send_progress_dialog is not None:
            self._send_progress_dialog.setValue(int(pct))
            self._send_progress_dialog.setLabelText(msg)

    def _close_send_progress(self):
        if self._send_progress_dialog is not None:
            dlg = self._send_progress_dialog
            self._send_progress_dialog = None
            try:
                dlg.reset()
                dlg.close()
            except Exception:
                pass

    def _show_success_dialog(self, build_id):
        show_sent_successfully_dialog(self, build_id)

    def _on_done(self, build_id, error):
        self._busy = False
        self.send_btn.setEnabled(True)
        self.discover_btn.setEnabled(True)
        self._close_send_progress()
        if error:
            QMessageBox.critical(self, tr("send_failed_title"), str(error))
            self.status_label.setText(str(error))
        else:
            self.progress.setValue(100)
            self.status_label.setText(f"Sent successfully (Build ID: {build_id})")
            self._show_success_dialog(build_id)

    def _on_discovered(self, printers):
        self._busy = False
        self.discover_btn.setEnabled(True)
        self.send_btn.setEnabled(True)
        self.printer_combo.clear()
        printers = printers or []
        for p in printers:
            self.printer_combo.addItem(f"{p.get('name','Cube 3')} ({p.get('ip','?')}) - {p.get('status','')}", p)
        if printers:
            self.ip_edit.setText(printers[0].get("ip", ""))
            self.status_label.setText(tr("found_printers", count=len(printers)))
        else:
            self.status_label.setText(tr("no_printers"))

    def on_printer_selected(self, idx):
        data = self.printer_combo.currentData()
        if isinstance(data, dict) and data.get("ip"):
            self.ip_edit.setText(data["ip"])

    def on_discover(self):
        if self._busy:
            return
        self._busy = True
        self.discover_btn.setEnabled(False)
        self.send_btn.setEnabled(False)
        self.status_label.setText(tr("scanning"))
        self.progress.setValue(0)

        def worker():
            try:
                printers = discover_cube3_printers(timeout_s=3.0, log=lambda m: self.log_signal.emit(m))
                self.discovered_signal.emit(printers)
            except Exception as e:
                self.log_signal.emit(tr("discovery_failed", error=e))
                self.discovered_signal.emit([])

        threading.Thread(target=worker, daemon=True).start()

    def _get_default_filename(self) -> str:
        try:
            job_name = CuraApplication.getInstance().getPrintInformation().jobName
            if job_name:
                safe = re.sub(r'[\\/:*?"<>|]+', "_", job_name).strip()
                if safe:
                    return f"{safe}.cube3" if not safe.lower().endswith(".cube3") else safe
        except Exception:
            pass
        return "cura_print.cube3"

    def on_send(self):
        if self._busy:
            return
        ip = self.ip_edit.text().strip()
        if not ip or not re.fullmatch(r"\d{1,3}(\.\d{1,3}){3}", ip):
            QMessageBox.warning(self, tr("invalid_ip_title"), tr("invalid_ip_msg"))
            return
        prefs = CuraApplication.getInstance().getPreferences()
        prefs.setValue(PREF_LAST_IP, ip)
        name = self._get_default_filename()

        self._busy = True
        self.send_btn.setEnabled(False)
        self.discover_btn.setEnabled(False)
        self.progress.setValue(0)
        prompt_language_selection_if_needed(self)
        self.status_label.setText(tr("generating"))

        # Progress dialog shown in the middle of the screen during send.
        self._send_progress_dialog = QProgressDialog(tr("preparing"), "", 0, 100, self)
        self._send_progress_dialog.setWindowTitle(tr("sending_title"))
        self._send_progress_dialog.setWindowModality(Qt.WindowModality.ApplicationModal)
        self._send_progress_dialog.setCancelButton(None)  # No cancel; send is in progress
        self._send_progress_dialog.setAutoClose(False)
        self._send_progress_dialog.setAutoReset(False)
        self._send_progress_dialog.setMinimumDuration(0)
        self._send_progress_dialog.setValue(0)
        self._send_progress_dialog.setMinimumWidth(360)
        _center_widget_on_screen(self._send_progress_dialog)
        self._send_progress_dialog.show()

        # Generate on the main Qt thread so Cura scene & machine stack access is thread-safe.
        try:
            cube3_data = self.plugin.generate_cube3_bytes()
        except Exception as e:
            Logger.logException("e", "Cube3WifiSender generate failed")
            self._on_done(None, e)
            return

        if self._send_progress_dialog is not None:
            self._send_progress_dialog.setLabelText(tr("connecting"))

        def worker():
            try:
                build_id = send_cube3_file(
                    ip,
                    name,
                    cube3_data,
                    progress_cb=lambda pct, msg: self.status_signal.emit(pct, msg),
                    log_cb=lambda msg: self.log_signal.emit(msg),
                )
                self.done_signal.emit(build_id, None)
            except Exception as e:
                Logger.logException("e", "Cube3WifiSender send failed")
                self.done_signal.emit(None, e)

        threading.Thread(target=worker, daemon=True).start()


class Cube3WifiSender(QObject, Extension):
    def __init__(self):
        super().__init__()
        self._dialog = None
        # Ensure prefs exist and ask for language on first run BEFORE building menu labels.
        prefs = CuraApplication.getInstance().getPreferences()
        prefs.addPreference(PREF_LANGUAGE, "en")
        prefs.addPreference(PREF_LANGUAGE_SELECTED, False)
        try:
            prompt_language_selection_if_needed(None)
        except Exception:
            Logger.logException("w", "Cube3WifiSender: failed to show language selector during init")
        self.setMenuName(catalog.i18nc("@item:inmenu", tr("menu_name")))
        self.addMenuItem(catalog.i18nc("@item:inmenu", tr("menu_send")), self.show_send_dialog)
        Logger.log("i", "Cube3WifiSender: initialized")

    def _get_sliceable_nodes(self):
        scene = CuraApplication.getInstance().getController().getScene()
        nodes = []
        for node in BreadthFirstIterator(scene.getRoot()):
            if node.callDecoration("isSliceable"):
                nodes.append(node)
        return nodes

    def generate_cube3_bytes(self) -> bytes:
        """Generate .cube3 bytes from current scene using Cube3Writer/CubeproWriter."""
        nodes = self._get_sliceable_nodes()
        if not nodes:
            raise RuntimeError("No sliceable models found on the build plate.")

        writer = PluginRegistry.getInstance().getPluginObject("Cube3Writer")
        writer_name = "Cube3Writer"
        if writer is None:
            writer = PluginRegistry.getInstance().getPluginObject("CubeproWriter")
            writer_name = "CubeproWriter"
        if writer is None:
            raise RuntimeError(
                "Cube3Writer/CubeproWriter not found. Install mirdoc's CubePrinterPlugin (provides Cube3/Cubepro writers), then try again."
            )

        stream = BytesIO()
        ok = writer.write(stream, nodes)
        if not ok:
            info = ""
            try:
                info = writer.getInformation() or ""
            except Exception:
                pass
            raise RuntimeError(f"{writer_name} failed to generate .cube3. {info}".strip())

        data = stream.getvalue()
        if not data:
            raise RuntimeError("Generated .cube3 data was empty.")
        Logger.log("i", "Cube3WifiSender: generated %d bytes via %s", len(data), writer_name)
        return data

    def show_send_dialog(self):
        try:
            prompt_language_selection_if_needed()
            # Recreate so language changes apply immediately.
            self._dialog = Cube3WifiSendDialog(plugin=self)
            self._dialog.show()
            self._dialog.raise_()
            self._dialog.activateWindow()
        except Exception:
            Logger.logException("e", "Cube3WifiSender: failed to show dialog")
            Message("Cube 3 Wi-Fi Sender: failed to open dialog.", title="Cube 3 Wi-Fi Sender").show()


class Cube3PrinterPickerDialog(QDialog):
    """Lets the user pick one printer after a full discovery sweep finishes."""

    def __init__(self, printers, parent=None):
        widget_parent = parent if isinstance(parent, QWidget) else None
        super().__init__(widget_parent)
        self.setWindowTitle("Select Cube 3 Printer")
        self.resize(420, 260)
        self.selected_printer = None
        self._printers = printers or []

        layout = QVBoxLayout(self)
        layout.addWidget(QLabel("Discovered Cube 3 printers (select one to activate):"))

        self.list_widget = QListWidget()
        for p in self._printers:
            name = p.get("name", "Cube 3")
            ip = p.get("ip", "?")
            status = p.get("status", "Online")
            self.list_widget.addItem(f"{name} ({ip}) — {status}")
        if self.list_widget.count() > 0:
            self.list_widget.setCurrentRow(0)
        self.list_widget.itemDoubleClicked.connect(self._accept_selected)
        layout.addWidget(self.list_widget)

        btn_row = QHBoxLayout()
        btn_row.addStretch(1)
        self.use_btn = QPushButton("Use Selected")
        self.use_btn.clicked.connect(self._accept_selected)
        btn_row.addWidget(self.use_btn)

        self.cancel_btn = QPushButton("Cancel")
        self.cancel_btn.clicked.connect(self.reject)
        btn_row.addWidget(self.cancel_btn)
        layout.addLayout(btn_row)

    def _accept_selected(self):
        row = self.list_widget.currentRow()
        if 0 <= row < len(self._printers):
            self.selected_printer = self._printers[row]
            self.accept()


class Cube3NetworkOutputDevice(OutputDevice):
    """Represents a discovered or manually configured Cube 3 over TCP/UDP."""

    def __init__(self, device_id: str, name: str, ip: str, status: str, extension):
        super().__init__(device_id)
        self.ip = ip
        self.status_text = status
        self._extension = extension
        self._send_progress_dialog = None
        self.setName(f"{name} ({ip})")
        self.setShortDescription(f"Cube 3 Wi-Fi — {status}")
        self.setDescription(f"Send .cube3 to Cube 3 at {ip}:{CONTROL_PORT}")
        self.setPriority(2)
        if hasattr(self, "setWritable"):
            try:
                self.setWritable(True)
            except Exception:
                pass

    def _ui_parent(self):
        # Cura's getMainWindow() is a QML MainWindow wrapper, NOT a QWidget.
        # Passing it as a Qt parent raises TypeError, so only return real widgets.
        try:
            mw = CuraApplication.getInstance().getMainWindow()
            if isinstance(mw, QWidget):
                return mw
        except Exception:
            pass
        return None

    def _start_write_progress(self):
        """Show a centered progress bar while the Cube 3 Wi-Fi button send runs."""
        try:
            prompt_language_selection_if_needed(self._ui_parent())
            parent = self._ui_parent()
            dlg = QProgressDialog(tr("preparing"), "", 0, 100, parent)
            dlg.setWindowTitle(tr("sending_title"))
            dlg.setWindowModality(Qt.WindowModality.ApplicationModal)
            dlg.setCancelButton(None)
            dlg.setAutoClose(False)
            dlg.setAutoReset(False)
            dlg.setMinimumDuration(0)
            dlg.setValue(0)
            dlg.setMinimumWidth(360)
            dlg.setWindowFlags(dlg.windowFlags() | Qt.WindowType.WindowStaysOnTopHint)
            _center_widget_on_screen(dlg)
            self._send_progress_dialog = dlg
            dlg.show()
            dlg.raise_()
            dlg.activateWindow()
        except Exception:
            Logger.logException("e", "Cube3Net: failed to show send progress dialog")

    def _update_write_progress(self, pct, msg):
        try:
            if self._send_progress_dialog is not None:
                self._send_progress_dialog.setValue(int(pct))
                self._send_progress_dialog.setLabelText(str(msg))
            self.writeProgress.emit(self, float(pct))
        except Exception:
            pass

    def _close_write_progress(self):
        dlg = getattr(self, "_send_progress_dialog", None)
        if dlg is not None:
            self._send_progress_dialog = None
            try:
                dlg.reset()
                dlg.close()
            except Exception:
                pass

    def _finish_write_success(self, build_id):
        try:
            self._close_write_progress()
            self.writeFinished.emit(self)
            show_sent_successfully_dialog(self._ui_parent(), build_id)
        except Exception:
            Logger.logException("e", "Cube3Net: failed to show success dialog")

    def _finish_write_error(self, exc):
        try:
            self._close_write_progress()
            self.writeError.emit(self)
            Message(str(exc), title=tr("send_failed_title")).show()
        except Exception:
            Logger.logException("e", "Cube3Net: failed to show error message")

    def requestWrite(self, nodes, file_name=None, limit_mimetypes=None, file_handler=None, **kwargs):
        self.writeStarted.emit(self)
        try:
            if self._extension is None:
                raise RuntimeError("Cube3WifiSender extension is not initialized.")
            cube3_data = self._extension.generate_cube3_bytes()
            out_name = file_name or "cura_print.cube3"
            if not out_name.lower().endswith(".cube3"):
                out_name += ".cube3"

            self._start_write_progress()

            def _worker():
                try:
                    build_id = send_cube3_file(
                        self.ip,
                        out_name,
                        cube3_data,
                        progress_cb=lambda pct, msg: CuraApplication.getInstance().callLater(
                            self._update_write_progress, pct, msg
                        ),
                        log_cb=lambda msg: Logger.log("i", "Cube3Net: %s", msg),
                    )
                    Logger.log("i", "Cube3Net: sent file build_id=%s", build_id)
                    CuraApplication.getInstance().callLater(self._finish_write_success, build_id)
                except Exception as exc:
                    Logger.logException("e", "Cube3Net: write failed")
                    CuraApplication.getInstance().callLater(self._finish_write_error, exc)

            threading.Thread(target=_worker, daemon=True).start()
        except Exception as exc:
            self.writeError.emit(self)
            err_cls = getattr(OutputDeviceError, "WriteRequestFailedError", RuntimeError)
            raise err_cls(str(exc)) from exc


class Cube3NetworkOutputDevicePlugin(OutputDevicePlugin):
    """Auto-connects to the saved Cube 3 IP on startup, falling back to UDP discovery."""

    def __init__(self, extension):
        super().__init__()
        self._extension = extension
        self._timer = None
        self._startup_sweep_started = False
        self._picker_open = False
        self._active_dev_id = None

        prefs = CuraApplication.getInstance().getPreferences()
        prefs.addPreference(PREF_LAST_IP, "")
        prefs.addPreference(PREF_LAST_NAME, "Cube 3")
        prefs.addPreference(PREF_AUTO_CONNECT, True)

    def start(self):
        self._timer = QTimer()
        self._timer.setInterval(30000)
        self._timer.timeout.connect(self._refresh_active_only)
        self._timer.start()

        # First-run only: ask for language once, then never again.
        QTimer.singleShot(1000, self._prompt_language_once)
        QTimer.singleShot(1500, self._run_startup_discovery)

    def _prompt_language_once(self):
        try:
            prompt_language_selection_if_needed(None)
        except Exception:
            Logger.logException("w", "Cube3WifiSender: failed to show language selector")

    def _run_startup_discovery(self):
        if self._startup_sweep_started:
            return
        self._startup_sweep_started = True

        prefs = CuraApplication.getInstance().getPreferences()
        saved_ip = (prefs.getValue(PREF_LAST_IP) or "").strip()
        saved_name = (prefs.getValue(PREF_LAST_NAME) or "Cube 3").strip()
        auto_connect = bool(prefs.getValue(PREF_AUTO_CONNECT))

        def _worker():
            # Full UDP broadcast sweep first so we can detect multiple printers
            # even when a saved printer IP is already known.
            printers = discover_cube3_printers(timeout_s=2.5)

            # If the saved IP wasn't found via UDP, probe it directly (handles
            # UDP-blocked/slow cases) and include it as a selectable option.
            if auto_connect and saved_ip and not any(p.get("ip") == saved_ip for p in printers):
                direct = query_cube3_printer(saved_ip, timeout_s=1.5)
                if direct is not None:
                    printers.append(direct)
                elif not printers:
                    # Saved IP is offline and nothing else was discovered; keep it as standby.
                    printers = [{"name": saved_name, "ip": saved_ip, "status": "Offline / Standby"}]

            CuraApplication.getInstance().callLater(self._handle_discovery_results, printers, saved_ip, saved_name, auto_connect)

        threading.Thread(target=_worker, daemon=True).start()

    def _handle_discovery_results(self, printers, saved_ip: str, saved_name: str, auto_connect: bool):
        printers = printers or []

        # Multiple printers found -> always show picker so the user can choose,
        # even when a saved printer IP exists.
        if len(printers) > 1 and not self._picker_open:
            self._picker_open = True
            try:
                dlg = Cube3PrinterPickerDialog(printers, parent=None)
                if dlg.exec() == QDialog.DialogCode.Accepted and dlg.selected_printer:
                    self._activate_printer(dlg.selected_printer, silent=False)
            finally:
                self._picker_open = False
            return

        # Exactly one printer found -> auto-select it.
        if auto_connect and len(printers) == 1:
            self._activate_printer(printers[0], silent=True)
            return

        # No printers discovered at all, but we have a saved IP -> register standby.
        if auto_connect and saved_ip and not printers:
            Logger.log("i", "Cube3Net: registering offline saved printer %s (%s)", saved_name, saved_ip)
            self._activate_printer({"name": saved_name, "ip": saved_ip, "status": "Offline / Standby"}, silent=True)

    def _activate_printer(self, printer, silent: bool = False):
        ip = printer.get("ip")
        if not ip:
            return
        name = printer.get("name", "Cube 3")
        status = printer.get("status", "Online")

        prefs = CuraApplication.getInstance().getPreferences()
        prefs.setValue(PREF_LAST_IP, ip)
        prefs.setValue(PREF_LAST_NAME, name)

        mgr = CuraApplication.getInstance().getOutputDeviceManager()
        dev_id = f"cube3_{ip.replace('.', '_')}"

        for existing_id in list(mgr.getOutputDeviceIds()):
            if existing_id.startswith("cube3_") and existing_id != dev_id:
                mgr.removeOutputDevice(existing_id)

        dev = mgr.getOutputDevice(dev_id)
        if dev is None:
            dev = Cube3NetworkOutputDevice(
                device_id=dev_id,
                name=name,
                ip=ip,
                status=status,
                extension=self._extension,
            )
            mgr.addOutputDevice(dev)
        else:
            dev.status_text = status
            dev.setShortDescription(f"Cube 3 Wi-Fi — {status}")

        self._active_dev_id = dev_id

    def _refresh_active_only(self):
        if not self._active_dev_id:
            return
        mgr = CuraApplication.getInstance().getOutputDeviceManager()
        dev = mgr.getOutputDevice(self._active_dev_id)
        if dev is None or not getattr(dev, "ip", None):
            return
        ip = dev.ip

        def _worker():
            info = query_cube3_printer(ip, timeout_s=1.2)
            status = info.get("status", "Online") if info else "Offline"
            CuraApplication.getInstance().callLater(self._apply_status, self._active_dev_id, status)

        threading.Thread(target=_worker, daemon=True).start()

    def _apply_status(self, dev_id: str, status: str):
        mgr = CuraApplication.getInstance().getOutputDeviceManager()
        dev = mgr.getOutputDevice(dev_id)
        if dev is not None:
            dev.status_text = status
            dev.setShortDescription(f"Cube 3 Wi-Fi — {status}")

    def stop(self):
        if self._timer is not None:
            self._timer.stop()
            self._timer = None
        mgr = CuraApplication.getInstance().getOutputDeviceManager()
        for dev_id in list(mgr.getOutputDeviceIds()):
            if dev_id.startswith("cube3_"):
                mgr.removeOutputDevice(dev_id)
        self._active_dev_id = None
