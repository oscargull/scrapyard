#!/usr/bin/env python3
"""wireguard container control api

- runs inside the podman container
- manages WireGuard interfaces in the container's isolated network namespace without interfering with host networking
- exposes a small HTTP API so the host can switch relays
- traffic flows via the microsocks SOCKS5 proxy (started in entrypoint.sh)
"""

import os
import subprocess
from typing import Optional

from fastapi import FastAPI, Query
from fastapi.responses import JSONResponse
import uvicorn

app = FastAPI(title="wg control")

WG_CONFIG_DIR = os.getenv("WG_CONFIG_DIR", "/etc/wireguard")
SOCKS_HOST = "127.0.0.1"
SOCKS_PORT = 1080

_current_interface: Optional[str] = None


def list_relays() -> list[str]:
    """return all available relay codes from conf files"""
    return sorted(
        os.path.splitext(f.name)[0]
        for f in os.scandir(WG_CONFIG_DIR)
        if f.name.endswith(".conf")
    )


def wg_up(interface: str) -> tuple[bool, str]:
    """bring up a WG interface inside the container"""
    try:
        subprocess.run(
            ["wg-quick", "up", interface],
            capture_output=True,
            text=True,
            check=True,
        )
        return True, "ok"
    except subprocess.CalledProcessError as e:
        msg = (e.stderr or e.stdout or str(e)).strip()
        return False, msg
    except FileNotFoundError:
        return False, "wg-quick not found in container"


def wg_down(interface: str) -> tuple[bool, str]:
    """bring down a WG interface inside the container"""
    try:
        subprocess.run(
            ["wg-quick", "down", interface],
            capture_output=True,
            text=True,
            check=True,
        )
        return True, "ok"
    except subprocess.CalledProcessError as e:
        msg = (e.stderr or e.stdout or str(e)).strip()
        return False, msg
    except FileNotFoundError:
        return False, "wg-quick not found in container"


def get_current_interface() -> Optional[str]:
    """discover active WG interface via wg show"""
    try:
        result = subprocess.run(
            ["wg", "show", "interfaces"],
            capture_output=True,
            text=True,
            check=True,
        )
        interfaces = result.stdout.strip().split()
        return interfaces[0] if interfaces else None
    except Exception:
        return None


# ======================================================================
# control endpoints
# ======================================================================

@app.get("/health")
async def health():
    """liveness check"""
    return {"status": "ok"}


@app.get("/status")
async def status():
    """full tunnel status: active interface, wg output, relay count"""
    global _current_interface
    iface = get_current_interface() or _current_interface
    running = False
    wg_output = ""

    if iface:
        try:
            result = subprocess.run(
                ["wg", "show", iface],
                capture_output=True,
                text=True,
                check=True,
            )
            running = result.returncode == 0
            wg_output = result.stdout
        except Exception:
            pass

    return {
        "running": running,
        "relay": iface,
        "interface": iface,
        "wireguard_output": wg_output,
        "available_relays": len(list_relays()),
    }


@app.get("/relays")
async def relays():
    """list all available relay hostnames"""
    return {"relays": list_relays(), "count": len(list_relays())}


@app.post("/switch")
async def switch_relay(relay: str = Query(..., description="Relay hostname")):
    """switch the container to a different WG relay

    tears down any existing interface, then brings up the requested one
    """
    global _current_interface

    current = get_current_interface()
    if current:
        ok, msg = wg_down(current)
        if not ok:
            print(f"  [switch] down warning for {current}: {msg}")
    _current_interface = None

    ok, msg = wg_up(relay)
    if not ok:
        return JSONResponse(
            status_code=500,
            content={"success": False, "error": msg, "interface": relay},
        )

    _current_interface = relay
    return {"success": True, "interface": relay, "message": "ok"}


@app.post("/down")
async def down():
    """tear down the active WG interface"""
    global _current_interface
    iface = get_current_interface() or _current_interface
    if not iface:
        return {"success": True, "message": "no active interface"}

    ok, msg = wg_down(iface)
    _current_interface = None
    if not ok:
        return JSONResponse(
            status_code=500,
            content={"success": False, "error": msg, "interface": iface},
        )
    return {"success": True, "message": f"{iface} down"}


# ======================================================================
# dev-test endpoints
# ======================================================================

@app.get("/test/egress")
async def test_egress():
    """check egress IP by curling through the microsocks proxy"""
    try:
        result = subprocess.run(
            [
                "curl", "-s", "--max-time", "5",
                "--socks5-hostname", f"{SOCKS_HOST}:{SOCKS_PORT}",
                "https://ipinfo.io/ip",
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        return {"egress_ip": result.stdout.strip()}
    except subprocess.CalledProcessError as e:
        return JSONResponse(
            status_code=502,
            content={"error": e.stderr.strip() or "curl failed"},
        )


@app.post("/test/relay")
async def test_single_relay(relay: str = Query(..., description="Relay hostname")):
    """dev convenience: switch to a relay and report egress IP"""
    switch_result = await switch_relay(relay=relay)
    if isinstance(switch_result, JSONResponse):
        return switch_result

    egress = await test_egress()
    if isinstance(egress, JSONResponse):
        return JSONResponse(
            status_code=200,
            content={"relay": relay, "connected": True, "egress": None},
        )

    return {"relay": relay, "connected": True, "egress": egress}


if __name__ == "__main__":
    relays = list_relays()
    print(f"[sneaker-wg] Available relays: {len(relays)}")
    if relays:
        print(f"[sneaker-wg] Sample: {relays[:5]}")
    uvicorn.run(app, host="0.0.0.0", port=8080, log_level="info")
