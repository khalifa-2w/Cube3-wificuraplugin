## Support

If this plugin helped you, you can support development here:

<a href='https://ko-fi.com/A2G82CVB7U' target='_blank'><img height='36' style='border:0px;height:36px;' src='https://storage.ko-fi.com/cdn/kofi2.png?v=6' border='0' alt='Buy Me a Coffee at ko-fi.com' /></a>

# Cube 3 Wi-Fi Sender (Cura plugin)

A Cura plugin that sends encrypted `.cube3` print files directly to a **3D Systems Cube 3** printer over Wi-Fi.

It combines:
- The **.cube3 export pipeline** from [mirdoc/Cura-CubePrinterPlugin](https://github.com/mirdoc/Cura-CubePrinterPlugin) (`Cube3Writer` / `CubeproWriter`)
- **Cube 3 Wi-Fi send/discovery logic** (UDP discovery, TCP control/data transfer on ports 30304/30305, CRC verification, `BUILD_START`)

## Features

- **Send to Cube 3 from Cura** via the network output device / button (and also from *Extensions → Cube 3 Wi-Fi → Send to Cube 3 (Wi-Fi)...*).
- **Progress bar while sending** (upload/verification status), then a **"Sent Successfully!"** confirmation with the **Build ID**.
- **Auto-discovery + remembered printer**: saves the last printer IP, tries a fast direct TCP reconnect on startup, falls back to UDP discovery, and auto-selects when only one printer is found.
- **Offline/standby registration**: if the printer is off at startup, the saved printer is still registered and its status updates when it comes online.
- **First-run language selector** (English / Español), saved for future runs.

## Requirements

- **Ultimaker Cura 5.6 only 5.6 was tested idk about the others (plugin API/SDK as declared in `plugin.json`).
- [Cura-CubePrinterPlugin](https://github.com/mirdoc/Cura-CubePrinterPlugin) installed (this plugin uses its `Cube3Writer` to generate `.cube3` files; it does **not** reimplement `.cube3` encoding).
- A Cube 3 printer reachable on the same network.

## Installation (manual)

1. Install **Cura-CubePrinterPlugin** first and restart Cura.
2. Copy the plugin folder into your Cura plugins directory, e.g.:
   - Windows: `%APPDATA%\cura\<version>\plugins\Cube3WifiSender\`
3. Restart Cura.

> The plugin folder should contain `__init__.py`, `plugin.json`, and `Cube3WifiSender.py` (as in `files/plugins/Cube3WifiSupport/`).

## Usage

1. Slice/prepare your model in Cura using the Cube 3 setup provided by CubePrinterPlugin.
2. Press the **Cube 3 Wi-Fi** send button (or use *Extensions → Cube 3 Wi-Fi → Send to Cube 3 (Wi-Fi)...*).
3. On first run, pick your language (English / Español).
4. The plugin connects to the saved printer (or discovers one), shows a progress bar while sending, then shows **Sent Successfully!** with the Build ID.

### Where the printer IP is saved

Cura stores preferences in:
- Windows: `%APPDATA%\cura\<version>\cura.cfg`

Under:
```ini
[cube3_wifi_sender]
last_printer_ip = ...
last_printer_name = ...
auto_connect = True
language = en
language_selected = True
```

## How it works

1. Collects sliceable objects from the current Cura scene.
2. Generates encrypted `.cube3` bytes via the installed `Cube3Writer`.
3. Discovers/contacts the Cube 3 (UDP 30303 / TCP 30304).
4. Uploads `uint64_le(size) + cube3_bytes` to the printer-provided data port, waits for CRC verification (`file_state == 0`), then issues `BUILD_START`.

## Notes / limitations

- The Cube 3 `.cube3` export depends on the Cube 3 machine/material configuration from CubePrinterPlugin (so Cura emits the expected gcode format).
- Wi-Fi protocol behavior is based on observed Cube 3 firmware behavior; messages may vary by firmware.
- No print-start settings are exposed yet (sends the file and issues `BUILD_START`) starting the print from cura is being worked on but is most likely impossible.

## Credits

- [mirdoc/Cura-CubePrinterPlugin](https://github.com/mirdoc/Cura-CubePrinterPlugin) for the Cube 3 export/writer pipeline.
- Cube 3 Wi‑Fi protocol reverse-engineered by Me (based on Cube Print and Cube 3 printer firmware behavior) and originally implemented in my other project; this plugin ports that send/discovery/verification flow.
