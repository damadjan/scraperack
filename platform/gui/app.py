import asyncio
import json
import os
import shlex
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote
from zoneinfo import ZoneInfo, available_timezones

import httpx
from ago import human
from fastapi import Request
from fastapi.responses import Response
from nicegui import app, ui

from home import home_html, title

# The brand colors (docs/brand). Plugin pages read them from /brand.css.
BRAND = {"accent": "#059669", "accent-dark": "#047857", "accent-light": "#34d399"}
BRAND_CSS = ":root { " + " ".join(f"--{name}: {value};" for name, value in BRAND.items()) + " }\n"
BRAND_DIR = Path(__file__).with_name("brand")
INFO = "#7dd3fc"  # light blue for info notifications
CONTROLLER = os.getenv("SCRAPERACK_URL", "http://127.0.0.1:7070").rstrip("/")
PUBLIC_CONTROLLER = os.getenv("SCRAPERACK_PUBLIC_URL", "")
client = httpx.AsyncClient(base_url=CONTROLLER, timeout=10)
app.on_shutdown(client.aclose)
HOP_HEADERS = {"connection", "keep-alive", "transfer-encoding", "content-length", "host",
               "content-encoding"}


# The cluster's display timezone lives in the controller; this is the GUI's cached copy.
display = {"timezone": "UTC"}


async def refresh_timezone():
    while True:
        try:
            display["timezone"] = (await client.get("/v1/settings/timezone")).raise_for_status()                 .json()["timezone"]
        except Exception:
            pass
        await asyncio.sleep(30)


app.on_startup(lambda: asyncio.create_task(refresh_timezone()))


@app.get("/v1/settings/timezone", include_in_schema=False)
async def timezone_setting():
    """Plugin pages read the display timezone from here (same origin, no API key)."""
    response = await client.get("/v1/settings/timezone")
    return Response(response.content, status_code=response.status_code,
                    media_type=response.headers.get("content-type"))


@app.get("/brand.css", include_in_schema=False)
def brand_css():
    """Plugin pages link this for the brand colors (same origin, no API key)."""
    return Response(BRAND_CSS, media_type="text/css", headers={"Cache-Control": "max-age=300"})


app.add_static_files("/brand", BRAND_DIR)


@app.api_route("/plugins/{name}/{path:path}", methods=["GET", "POST", "PUT", "PATCH", "DELETE"],
               include_in_schema=False)
async def plugin_proxy(name: str, path: str, request: Request):
    """Serve plugin pages and APIs through the controller from the GUI's own origin."""
    headers = {key: value for key, value in request.headers.items() if key.lower() not in HOP_HEADERS}
    response = await client.request(
        request.method, f"/plugins/{quote(name, safe='')}/{path}",
        params=request.query_params, content=await request.body(), headers=headers, timeout=None,
    )
    return Response(response.content, status_code=response.status_code,
                    headers={key: value for key, value in response.headers.items()
                             if key.lower() not in HOP_HEADERS})
ui.add_css(BRAND_CSS + Path(__file__).with_name("style.css").read_text(), shared=True)
ui.add_head_html('<link rel="apple-touch-icon" href="/brand/apple-touch-icon.png">', shared=True)
ui.add_head_html('''<script>
function copyText(text) {
  if (window.isSecureContext && navigator.clipboard) return navigator.clipboard.writeText(text)
  // Plain-HTTP pages have no Clipboard API; copy through a selected textarea instead.
  // It goes inside the open dialog, whose focus trap would otherwise steal the selection.
  const host = document.activeElement?.closest('.q-dialog') || document.body
  const area = document.createElement('textarea')
  area.value = text
  area.setAttribute('readonly', '')
  area.style.cssText = 'position:fixed;top:0;left:0;opacity:0'
  host.appendChild(area)
  area.select()
  try { document.execCommand('copy') } finally { area.remove() }
}
function statusRenderer(params) {
  const status = params.value || 'unknown'
  return `<span class="status-pill status-${status}">${status.replaceAll('_', ' ')}</span>`
}
function progressRenderer(params) {
  const row = params.data
  if (row.kind !== 'import' && row.kind !== 'mirror') return ''
  const escape = value => String(value).replace(/[&<>"']/g, char => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[char]))
  const detail = `<small class="${row.status === 'failed' ? 'status-error' : ''}" title="${escape(row.detail)}">${escape(row.detail)}</small>`
  if (row.status !== 'importing' && row.status !== 'uploading') return `<div class="progress-cell">${detail}</div>`
  const bar = row.progress == null
    ? '<div class="progress-bar indeterminate"><span></span></div>'
    : `<div class="progress-bar"><span style="width:${(row.progress * 100).toFixed(1)}%"></span></div>`
  return `<div class="progress-cell">${bar}${detail}</div>`
}
function portsRenderer(params) {
  const ports = params.value || []
  if (!ports.length) return '<span class="muted">—</span>'
  const escape = value => String(value).replace(/[&<>"']/g, char => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[char]))
  const address = params.data.port_host
  const urlHost = address.includes(':') ? `[${address}]` : address
  return `<div class="port-list">${ports.map(port => {
    const endpoint = `${escape(address)}:${port.host_port}`
    const published = port.protocol === 'tcp' ? `<a href="http://${urlHost}:${port.host_port}" target="_blank">${endpoint}</a>` : `<code>${endpoint}</code>`
    return `<div class="port-map"><span>${escape(port.name)}</span>${published}<b>→</b><code>${port.guest_port}/${escape(port.protocol)}</code></div>`
  }).join('')}</div>`
}
</script>''', shared=True)


async def request(method, path, **kwargs):
    response = await client.request(method, path, **kwargs)
    if response.is_error:
        try:
            message = response.json()["error"]
        except Exception:
            message = response.text or response.reason_phrase
        raise RuntimeError(message)
    return None if response.status_code == 204 else response.json()


def notify_error(error):
    ui.notify(str(error), type="negative", position="top-right")


def notify_info(message):
    """Info notification: light blue with dark text."""
    ui.notify(message, type="info", textColor="grey-10")


class LoadingOverlay:
    """Blocks the page with a spinner while its data loads."""

    def __init__(self):
        with ui.dialog().props("persistent") as self.dialog:
            with ui.card().classes("items-center gap-3 px-8 py-6"):
                ui.spinner(size="xl")
                ui.label("Loading...").classes("text-base text-gray-300")

    @asynccontextmanager
    async def __call__(self):
        self.dialog.open()
        await asyncio.sleep(0.05)
        try:
            yield
        finally:
            self.dialog.close()


def on_page_open(load, every=None):
    """Runs `load` under the loading overlay once the page shows, then every `every` seconds."""
    loading = LoadingOverlay()

    async def first():
        async with loading():
            await load()
        if every:
            ui.timer(every, load)

    ui.timer(0.1, first, once=True)


def stamp(value):
    return datetime.fromtimestamp(value / 1000, ZoneInfo(display["timezone"])).strftime("%Y-%m-%d %H:%M:%S %Z") if value else "—"


def ago(value):
    delta = datetime.now(timezone.utc) - datetime.fromtimestamp(value / 1000, timezone.utc)
    return human(delta, precision=1)


def size(value):
    for unit in ("B", "KiB", "MiB", "GiB"):
        if value < 1024 or unit == "GiB":
            return f"{value:.1f} {unit}"
        value /= 1024


def parse_ports(value):
    result = []
    for item in filter(None, (item.strip() for item in value.split(","))):
        mapping, _, protocol = item.partition("/")
        protocol = protocol or "tcp"
        if protocol not in ("tcp", "udp"):
            raise ValueError(f"invalid port protocol: {protocol}")
        name, separator, mapping = mapping.partition("=")
        if not separator:
            mapping = name
            name = ""
        values = mapping.split(":")
        if len(values) == 1:
            host_port, guest_port = None, int(values[0])
        elif len(values) == 2:
            host_port, guest_port = map(int, values)
        else:
            raise ValueError(f"invalid port mapping: {item}")
        if not 0 < guest_port < 65536 or host_port is not None and not 0 < host_port < 65536:
            raise ValueError(f"invalid port number: {item}")
        result.append({"name": name or f"{guest_port}/{protocol}", "guest_port": guest_port,
                       "host_port": host_port, "protocol": protocol})
    return result


def _stroke_icon(body):
    return ('<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" '
            f'stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">{body}</svg>')


NAV_ICONS = {
    "home": _stroke_icon('<path d="M3.5 10.5 12 3.5l8.5 7"/>'
                         '<path d="M5.5 9v10.5a1 1 0 0 0 1 1H10v-5.5h4v5.5h3.5a1 1 0 0 0 1-1V9"/>'),
    "plugins": _stroke_icon('<rect x="3.5" y="3.5" width="7" height="7" rx="1.75"/>'
                            '<rect x="3.5" y="13.5" width="7" height="7" rx="1.75"/>'
                            '<rect x="13.5" y="13.5" width="7" height="7" rx="1.75"/>'
                            '<path d="M17 3.5v7M13.5 7h7"/>'),
    "vms": _stroke_icon('<rect x="6" y="6" width="12" height="12" rx="2"/>'
                        '<rect x="9.5" y="9.5" width="5" height="5" rx="1"/>'
                        '<path d="M9.5 2.5V6M14.5 2.5V6M9.5 18v3.5M14.5 18v3.5'
                        'M2.5 9.5H6M2.5 14.5H6M18 9.5h3.5M18 14.5h3.5"/>'),
    "pools": _stroke_icon('<rect x="2.5" y="3.5" width="8" height="7" rx="1.75"/>'
                          '<rect x="13.5" y="3.5" width="8" height="7" rx="1.75"/>'
                          '<rect x="8" y="13.5" width="8" height="7" rx="1.75"/>'
                          '<path d="M6.5 10.5v1.5a1 1 0 0 0 1 1M17.5 10.5v1.5a1 1 0 0 1-1 1"/>'),
    "images": _stroke_icon('<path d="M12 3 3 7.75l9 4.75 9-4.75z"/>'
                           '<path d="m3 12 9 4.75L21 12"/><path d="m3 16.25 9 4.75 9-4.75"/>'),
    "nodes": _stroke_icon('<rect x="3" y="3.5" width="18" height="7" rx="2"/>'
                          '<rect x="3" y="13.5" width="18" height="7" rx="2"/>'
                          '<path d="M7 7h.01M7 17h.01M11 7h6M11 17h6"/>'),
    "settings": _stroke_icon('<path d="M4 6.5h8.5M16.5 6.5H20M4 12h2.5M10.5 12H20M4 17.5h10M18 17.5h2"/>'
                             '<circle cx="14.5" cy="6.5" r="2"/><circle cx="8.5" cy="12" r="2"/>'
                             '<circle cx="16" cy="17.5" r="2"/>'),
    "mirrors": _stroke_icon('<ellipse cx="12" cy="5.5" rx="7.5" ry="2.5"/>'
                            '<path d="M4.5 5.5v13c0 1.4 3.4 2.5 7.5 2.5s7.5-1.1 7.5-2.5v-13"/>'
                            '<path d="M4.5 12c0 1.4 3.4 2.5 7.5 2.5s7.5-1.1 7.5-2.5"/>'),
    "keys": _stroke_icon('<circle cx="8" cy="15" r="4.5"/><path d="m11.2 11.8 8.3-8.3M16.5 6.5l2.5 2.5M14 9l2 2"/>'),
    "plugin": _stroke_icon('<path d="M20.5 7.5 12 3 3.5 7.5v9L12 21l8.5-4.5z"/>'
                           '<path d="M3.5 7.5 12 12l8.5-4.5M12 12v9"/>'),
}
def shell(active, plugins=()):
    """Page layout; ``plugins`` lists installed plugins for their sidebar entries."""
    ui.colors(primary=BRAND["accent"], info=INFO)
    drawer = ui.left_drawer(value=True).props("width=220 breakpoint=800 bordered").classes("app-drawer")
    with drawer:
        with ui.link(target="/").classes("nav-brand"):
            ui.image("/brand/logo.svg").classes("nav-logo")
            ui.label("Scraperack")
        plugin_links = [(f'plugin-{plugin["name"]}', f'/plugin/{quote(plugin["name"], safe="")}',
                         plugin.get("icon") or NAV_ICONS["plugin"],
                         title(plugin["name"]))
                        for plugin in plugins if plugin.get("gui") and plugin.get("enabled")]
        groups = [
            (None, [("dashboard", "/", NAV_ICONS["home"], "Home")]),
            ("Plugins", [*plugin_links, ("plugins", "/plugins", NAV_ICONS["plugins"], "Manage plugins")]),
            ("Virtualization", [
                ("vms", "/vms", NAV_ICONS["vms"], "MicroVMs"),
                ("pools", "/pools", NAV_ICONS["pools"], "VM Pools"),
                ("images", "/images", NAV_ICONS["images"], "Images"),
            ]),
            ("Infrastructure", [
                ("nodes", "/nodes", NAV_ICONS["nodes"], "Nodes"),
                ("mirrors", "/mirrors", NAV_ICONS["mirrors"], "Mirrors"),
                ("keys", "/keys", NAV_ICONS["keys"], "API keys"),
                ("settings", "/settings", NAV_ICONS["settings"], "Settings"),
            ]),
        ]
        for group, links in groups:
            if group:
                ui.label(group).classes("nav-group")
            for key, path, icon, label in links:
                with ui.link(target=path).classes(f"nav-link {'nav-active' if key == active else ''}"):
                    ui.html(icon, sanitize=False).classes("nav-icon")
                    ui.label(label).classes("nav-label")
    content = ui.column().classes("app-page")
    with content:
        ui.button(icon="menu", on_click=drawer.toggle).props("flat dense").classes("mobile-menu")
    return content


async def layout(active):
    try:
        plugins = await request("GET", "/v1/plugins")
    except Exception:
        plugins = []
    return shell(active, plugins)


async def pool_names():
    """Map pool names to the names their owners show for them."""
    return {pool["name"]: pool.get("display_name") or pool["name"]
            for pool in await request("GET", "/v1/pools")}


def owner_label(managed_by):
    if not managed_by:
        return "VM pool"
    return title(managed_by.removeprefix("plugin:")) + " plugin"


def table(columns, rows=None, selection=False, row_key=None):
    """A data grid that fills the rest of the page and pages as many rows as fit."""
    options = {
        "columnDefs": columns,
        "rowData": rows or [],
        "defaultColDef": {"sortable": True, "filter": "agTextColumnFilter", "resizable": True, "flex": 1,
                          "minWidth": 100, "cellDataType": False,
                          "filterParams": {"maxNumConditions": 10, "buttons": ["reset"]}},
        "pagination": True,
        "paginationAutoPageSize": True,
        "paginationPageSizeSelector": False,
    }
    if selection:
        options["rowSelection"] = {"mode": "singleRow", "checkboxes": False, "enableClickSelection": True}
    if row_key:
        options[":getRowId"] = f"(params) => String(params.data.{row_key})"
    grid = ui.aggrid(options, theme="balham", auto_size_columns=False).classes("data-grid")
    return grid.classes("clickable-grid") if selection else grid


def set_rows(element, rows):
    if element.options["rowData"] != rows:
        element.options["rowData"] = rows
        element.update()


class LiveRows:
    """Keeps a live grid current: after the first load it sends only the rows that changed."""

    def __init__(self, grid, key):
        self.grid, self.key, self.sent = grid, key, None

    def show(self, rows):
        current = {row[self.key]: row for row in rows}
        if self.sent is None:
            set_rows(self.grid, rows)
        else:
            transaction = {
                "add": [row for key, row in current.items() if key not in self.sent],
                "update": [row for key, row in current.items() if key in self.sent and row != self.sent[key]],
                "remove": [row for key, row in self.sent.items() if key not in current],
            }
            with self.grid.props.suspend_updates():
                self.grid.options["rowData"] = rows
            if any(transaction.values()):
                self.grid.run_grid_method("applyTransaction", transaction)
        self.sent = current


@ui.page("/")
async def dashboard():
    with await layout("dashboard"):
        with ui.column().classes("home-page"):
            with ui.row().classes("home-header"):
                status = ui.label("Connecting").classes("home-feed").props('role="status"')
            warning = ui.label().classes("home-warning")
            warning.set_visibility(False)
            sections = [ui.html("", sanitize=False).classes("w-full") for _ in range(2)]

    async def refresh():
        try:
            rendered = home_html(await request("GET", "/v1/capacity"))
            for section, html in zip(sections, rendered):
                if html != section.content:
                    section.set_content(html)
            warning.set_visibility(False)
            status.text = "Live"
            status.classes(add="connected")
        except Exception as error:
            status.text = "Stale" if sections[0].content else "Offline"
            status.classes(remove="connected")
            warning.text = f"Cluster feed unavailable. {error}"
            warning.set_visibility(True)

    on_page_open(refresh, every=2)


@ui.page("/nodes")
async def nodes_page():
    with await layout("nodes"):
        with ui.row().classes("toolbar"):
            ui.space()
            providers_button = ui.button("Providers", icon="public").props("outline no-caps")
        nodes = table([
            {"headerName": "Name", "field": "name"},
            {"headerName": "Provider", "field": "provider", "maxWidth": 160},
            {"headerName": "Status", "field": "status", "maxWidth": 120, ":cellRenderer": "statusRenderer"},
            {"headerName": "CPU allocation", "field": "cpu", "minWidth": 210},
            {"headerName": "RAM allocation", "field": "memory", "minWidth": 230},
            {"headerName": "Images", "field": "image_count", "maxWidth": 100},
            {"headerName": "Disks", "field": "disk_count", "maxWidth": 100},
            {"headerName": "Idle VMs", "field": "idle_count", "maxWidth": 110},
            {"headerName": "Concurrent VM starts", "field": "vm_start_concurrency", "minWidth": 190},
            {"headerName": "Last heartbeat", "field": "last_seen", "tooltipField": "last_seen_at", "minWidth": 150},
        ], row_key="id")
    live = LiveRows(nodes, "id")

    async def refresh():
        try:
            data = await request("GET", "/v1/nodes")
            rows = [
                {"id": node["id"], "name": node["name"], "provider": node["provider"],
                 "status": node_state(node), "draining": node["draining"],
                 "cpu_millis": node["cpu_millis"],
                 "cpu": f'{node["used_cpu_millis"] / 1000:g} / {node["cpu_millis"] / 1000:g} cores · '
                        f'{(node["used_cpu_millis"] / node["cpu_millis"] * 100 if node["cpu_millis"] else 0):.0f}%',
                 "memory": f'{node["used_memory_mib"]} / {node["memory_mib"]} MiB · '
                           f'{(node["used_memory_mib"] / node["memory_mib"] * 100 if node["memory_mib"] else 0):.0f}%',
                 "image_count": len(node["images"]),
                 "disk_count": len(node.get("disks", [])),
                 "idle_count": sum(node.get("idle_instances", {}).values()),
                 "vm_start_concurrency": node.get("vm_start_concurrency")
                                         or max(1, node["cpu_millis"] // 2000),
                 "last_seen": ago(node["last_seen_ms"]),
                 "last_seen_at": stamp(node["last_seen_ms"])}
                for node in data
            ]
            live.show(rows)
        except Exception as error:
            notify_error(error)

    async def settings(event):
        selected = event.args.get("data")
        if not selected:
            return
        with ui.dialog() as dialog, ui.card().classes("detail-dialog"):
            with ui.row().classes("items-center w-full"):
                ui.label(f'{selected["name"]} settings').classes("section-title")
                ui.space()
                ui.button(icon="close", on_click=dialog.close).props("flat dense")
            concurrency = ui.number(
                "Concurrent VM starts", value=selected["vm_start_concurrency"], min=1,
                step=1, precision=0,
            ).classes("w-64")
            ui.label("Limits simultaneous cold and warm microVM starts on this node.") \
                .classes("text-sm muted")

            async def save_settings():
                try:
                    await request("PATCH", f'/v1/nodes/{selected["id"]}', json={
                        "vm_start_concurrency": int(concurrency.value),
                    })
                    dialog.close()
                    ui.notify(f'Updated {selected["name"]}', type="positive")
                    await refresh()
                except Exception as error:
                    notify_error(error)

            with ui.dialog() as confirm, ui.card():
                ui.label(f'Revoke {selected["name"]}?').classes("section-title")
                ui.label("This removes the node from the cluster.") \
                    .classes("text-sm muted")
                with ui.row().classes("w-full justify-end"):
                    ui.button("Cancel", on_click=confirm.close).props("flat no-caps")
                    ui.button("Revoke", color="negative", on_click=lambda: confirm.submit(True)) \
                        .props("no-caps")

            async def revoke():
                if not await confirm:
                    return
                try:
                    await request("DELETE", f'/v1/nodes/{selected["id"]}')
                    dialog.close()
                    ui.notify(f'Revoked {selected["name"]}', type="positive")
                    await refresh()
                except Exception as error:
                    notify_error(error)

            async def set_draining(draining):
                try:
                    await request("PATCH", f'/v1/nodes/{selected["id"]}', json={"draining": draining})
                    dialog.close()
                    ui.notify(f'{"Draining" if draining else "Resumed"} {selected["name"]}',
                              type="positive")
                    await refresh()
                except Exception as error:
                    notify_error(error)

            ui.label("Draining stops new tasks and warm microVMs on this node; running tasks "
                     "finish. Revoke it once it is drained.").classes("text-sm muted")
            with ui.row().classes("w-full items-center"):
                ui.button("Revoke", icon="link_off", color="negative", on_click=revoke) \
                    .props("outline no-caps")
                if selected["draining"]:
                    ui.button("Resume", icon="play_arrow", on_click=lambda: set_draining(False)) \
                        .props("outline no-caps")
                else:
                    ui.button("Drain", icon="pause", on_click=lambda: set_draining(True)) \
                        .props("outline no-caps")
                ui.space()
                ui.button("Cancel", on_click=dialog.close).props("flat no-caps")
                ui.button("Save", on_click=save_settings).props("no-caps")
        dialog.open()

    async def open_providers():
        try:
            providers, mirrors = await asyncio.gather(
                request("GET", "/v1/providers"), request("GET", "/v1/mirrors"))
        except Exception as error:
            notify_error(error)
            return
        mirror_options = {"": "Controller (no mirror)",
                          **{mirror["name"]: f'{mirror["name"]} · {mirror["region"]}'
                             for mirror in mirrors}}
        with ui.dialog() as dialog, ui.card().classes("detail-dialog"):
            with ui.row().classes("items-center w-full"):
                ui.label("Providers").classes("section-title")
                ui.space()
                ui.button(icon="close", on_click=dialog.close).props("flat dense")
            ui.label("Nodes join a provider with --provider. Tasks and warm microVMs go to the provider "
                     "with the lowest priority first; other providers take the overflow. A provider "
                     "with a mirror downloads images and disks from it instead of the controller.") \
                .classes("text-sm muted")
            inputs = {}
            for provider in providers:
                with ui.row().classes("w-full items-center no-wrap"):
                    ui.label(provider["name"]).classes("grow mono")
                    ui.label(f'{provider["nodes"]} node{"" if provider["nodes"] == 1 else "s"}') \
                        .classes("text-sm muted")
                    priority = ui.number("Priority", value=provider["priority"], step=1,
                                         precision=0).classes("w-32")
                    mirror = ui.select(mirror_options, value=provider.get("mirror") or "",
                                       label="Mirror").classes("w-64")
                    inputs[provider["name"]] = (provider, priority, mirror)

            async def save_providers():
                try:
                    for name, (current, priority, mirror) in inputs.items():
                        wanted = {"priority": int(priority.value or 0), "mirror": mirror.value or None}
                        if wanted != {"priority": current["priority"], "mirror": current.get("mirror")}:
                            await request("PUT", f"/v1/providers/{name}", json=wanted)
                    dialog.close()
                    ui.notify("Saved providers", type="positive")
                except Exception as error:
                    notify_error(error)

            with ui.row().classes("w-full"):
                ui.space()
                ui.button("Cancel", on_click=dialog.close).props("flat no-caps")
                ui.button("Save", on_click=save_providers).props("no-caps")
        dialog.open()

    providers_button.on_click(open_providers)
    nodes.classes("clickable-grid").on("cellClicked", settings, ["data"])
    on_page_open(refresh, every=1)

SCALEWAY_REGIONS = {"fr-par": "Paris (fr-par)", "nl-ams": "Amsterdam (nl-ams)", "pl-waw": "Warsaw (pl-waw)"}


def duration(seconds):
    if seconds < 90:
        return f"{seconds:.0f} s"
    if seconds < 90 * 60:
        return f"{seconds / 60:.0f} min"
    return f"{seconds / 3600:.1f} h"


def mirror_row(mirror):
    status = mirror["status"]
    state = status["state"]
    detail = f'{status["uploaded"]} of {status["artifacts"]} · ' \
             f'{size(status["uploaded_bytes"])} of {size(status["bytes"])}'
    if status.get("current"):
        detail = f'{status["current"]} · {detail}'
        speed = status.get("bytes_per_second")
        if speed:
            left = status["bytes"] - status["uploaded_bytes"]
            detail += f' · {size(speed)}/s · about {duration(left / speed)} left'
    if status.get("error"):
        detail = status["error"] if state == "error" else f'{detail} · last error: {status["error"]}'
    return {
        "row_id": mirror["name"], "kind": "mirror", "name": mirror["name"],
        "region": SCALEWAY_REGIONS.get(mirror["region"], mirror["region"]),
        "status": state, "detail": detail,
        "progress": status["uploaded_bytes"] / status["bytes"] if status["bytes"] else None,
        "providers": ", ".join(mirror["providers"]) or "—",
        "checked": ago(status["checked_at_ms"]) if status.get("checked_at_ms") else "—",
    }


@ui.page("/mirrors")
async def mirrors_page():
    with await layout("mirrors"):
        with ui.row().classes("toolbar items-center no-wrap"):
            with ui.column().classes("gap-0"):
                ui.label("Scaleway Object Storage").classes("section-title")
                ui.label("A bucket with every image and disk, kept in sync. Providers that use it "
                         "(Nodes › Providers) download from it instead of the controller.") \
                    .classes("text-sm muted")
            ui.space()
            add_button = ui.button("Add mirror", icon="add").props("unelevated no-caps")
        mirrors = table([
            {"headerName": "Name", "field": "name"},
            {"headerName": "Region", "field": "region", "maxWidth": 200},
            {"headerName": "Status", "field": "status", "maxWidth": 130, ":cellRenderer": "statusRenderer"},
            {"headerName": "Progress", "field": "progress", "minWidth": 380, ":cellRenderer": "progressRenderer",
             "sortable": False, "filter": False},
            {"headerName": "Used by", "field": "providers", "maxWidth": 200},
            {"headerName": "Checked", "field": "checked", "maxWidth": 150},
        ], row_key="row_id")
    mirrors.classes("clickable-grid")
    live = LiveRows(mirrors, "row_id")
    dialogs = ui.element("div")

    async def refresh():
        try:
            live.show([mirror_row(mirror) for mirror in await request("GET", "/v1/mirrors")])
        except Exception as error:
            notify_error(error)

    def open_add():
        with dialogs, ui.dialog() as dialog, ui.card().classes("detail-dialog"):
            with ui.row().classes("items-center w-full"):
                ui.label("Add Scaleway Object Storage mirror").classes("section-title")
                ui.space()
                ui.button(icon="close", on_click=dialog.close).props("flat dense")
            with ui.element("ol").classes("text-sm muted key-steps"):
                ui.html('<li>In the <a href="https://console.scaleway.com/iam/api-keys" target="_blank" '
                        'rel="noopener">Scaleway console</a>, open <b>IAM &amp; API keys › API keys</b> and '
                        'click <b>Generate API key</b>.</li>', sanitize=False)
                ui.html("<li>Choose yourself as the bearer, or an IAM application with the "
                        "<b>ObjectStorageFullAccess</b> permission set.</li>", sanitize=False)
                ui.html("<li>For <i>Will this API key be used for Object Storage?</i> choose <b>Yes, set up "
                        "preferred Project</b>: the bucket is created in that project.</li>", sanitize=False)
                ui.html("<li>Copy the <b>access key</b> and the <b>secret key</b>; Scaleway shows the "
                        "secret only once.</li>", sanitize=False)
            ui.label("The name becomes the bucket's name: 3 to 63 lowercase letters, digits, and dashes, "
                     "unique across Scaleway. Pick the region your machines rent in; downloads within "
                     "a region are free.").classes("text-sm muted")
            name = ui.input("Name", placeholder="scraperack-waw").classes("w-full")
            region = ui.select(SCALEWAY_REGIONS, value="pl-waw", label="Region").classes("w-full")
            with ui.row().classes("w-full no-wrap"):
                access_key = ui.input("Access key").classes("grow")
                secret_key = ui.input("Secret key").props("type=password").classes("grow")
            status = ui.label().classes("text-sm status-error")
            with ui.row().classes("w-full justify-end"):
                ui.button("Cancel", on_click=dialog.close).props("flat no-caps")
                submit = ui.button("Create", icon="add").props("unelevated no-caps")

            async def create():
                submit.props("loading")
                status.text = ""
                try:
                    await request("POST", "/v1/mirrors", json={
                        "name": name.value.strip(), "kind": "scaleway", "region": region.value,
                        "access_key": access_key.value.strip(), "secret_key": secret_key.value.strip(),
                    })
                    dialog.close()
                    ui.notify(f"Created {name.value.strip()}; uploading starts now", type="positive")
                    await refresh()
                except Exception as error:
                    status.text = str(error)
                finally:
                    submit.props(remove="loading")

            submit.on_click(create)
        dialog.open()

    async def open_mirror(event):
        selected = event.args.get("data")
        if not selected:
            return
        with dialogs, ui.dialog() as dialog, ui.card().classes("detail-dialog"):
            with ui.row().classes("items-center w-full"):
                ui.label(selected["name"]).classes("section-title")
                ui.space()
                ui.button(icon="close", on_click=dialog.close).props("flat dense")
            with ui.element("div").classes("detail-grid"):
                detail_card("Region", selected["region"])
                detail_card("Status", selected["status"].replace("_", " "))
                detail_card("Used by", selected["providers"])
            ui.label(selected["detail"]).classes("text-sm muted")
            ui.label("Replace keys").classes("section-title")
            with ui.row().classes("w-full no-wrap"):
                access_key = ui.input("Access key").classes("grow")
                secret_key = ui.input("Secret key").props("type=password").classes("grow")
            status = ui.label().classes("text-sm status-error")

            async def replace_keys():
                try:
                    await request("PATCH", f'/v1/mirrors/{selected["name"]}', json={
                        "access_key": access_key.value.strip(), "secret_key": secret_key.value.strip()})
                    dialog.close()
                    ui.notify("Replaced the keys", type="positive")
                    await refresh()
                except Exception as error:
                    status.text = str(error)

            async def delete():
                if not await confirm(f'Delete {selected["name"]}?',
                                     "This empties and deletes the bucket. Providers must stop using "
                                     "the mirror first.", "Delete"):
                    return
                try:
                    await request("DELETE", f'/v1/mirrors/{selected["name"]}')
                    dialog.close()
                    ui.notify(f'Deleted {selected["name"]}', type="positive")
                    await refresh()
                except Exception as error:
                    status.text = str(error)

            with ui.row().classes("w-full items-center"):
                ui.button("Delete", icon="delete", color="negative", on_click=delete) \
                    .props("outline no-caps")
                ui.space()
                ui.button("Cancel", on_click=dialog.close).props("flat no-caps")
                ui.button("Replace keys", on_click=replace_keys).props("no-caps")
        dialog.open()

    add_button.on_click(open_add)
    mirrors.on("cellClicked", open_mirror, ["data"])
    on_page_open(refresh, every=2)


def node_state(node):
    """What the node list shows: offline, drained, draining, or its sync status."""
    if not node["online"]:
        return "offline"
    if node["drained"]:
        return "drained"
    if node["draining"]:
        return "draining"
    return node["status"]


def import_detail(job):
    """What an import row shows under its progress bar."""
    if job["status"] == "failed":
        return job.get("error") or "Import failed"
    detail = job["stage"]
    if job["stage"] == "Pulling" and job.get("downloaded"):
        detail += f' · {size(job["downloaded"])}'
        if job.get("total"):
            detail += f' / {size(job["total"])}'
    return detail


def image_status(image):
    return "ready" if image["compatible"] else "incompatible"


def image_rows(images, imports):
    rows = []
    for job in imports:
        if job["status"] == "succeeded":
            continue
        rows.append({
            "row_id": job["id"], "kind": "import", "name": job["name"],
            "status": {"running": "importing"}.get(job["status"], job["status"]),
            "progress": job.get("progress"), "detail": import_detail(job),
            "display_size": "—",
        })
    for image in images:
        rows.append({
            "row_id": image["id"], "kind": "image", "name": image["name"],
            "status": image_status(image), "progress": None, "detail": "",
            "display_size": size(image["size"]),
        })
    return rows


def detail_card(label, value, classes=""):
    with ui.element("div").classes("detail-card"):
        ui.label(label).classes("detail-label")
        ui.label(value or "—").classes(f"detail-value {classes}")


def copy_text(text):
    """Copy to the browser clipboard; works on plain HTTP, unlike ui.clipboard."""
    ui.run_javascript(f"copyText({json.dumps(text)})")


def log_block(title="Log"):
    with ui.row().classes("items-center w-full"):
        ui.label(title).classes("section-title")
        ui.space()
        copy = ui.button("Copy log", icon="content_copy").props("flat dense no-caps")
    log = ui.code("Loading…", language="plaintext").classes("json-code w-full import-log")

    def copy_log():
        copy_text(log.content)
        notify_info("Log copied")

    copy.on_click(copy_log)
    return log


async def confirm(title, message, action):
    with ui.dialog() as dialog, ui.card():
        ui.label(title).classes("section-title")
        ui.label(message).classes("text-sm muted")
        with ui.row().classes("w-full justify-end"):
            ui.button("Keep", on_click=dialog.close).props("flat no-caps")
            ui.button(action, color="negative", on_click=lambda: dialog.submit(True)).props("no-caps")
    return await dialog


@ui.page("/images")
async def images_page():
    with await layout("images"):
        with ui.row().classes("toolbar"):
            ui.space()
            import_button = ui.button("Import image", icon="download").props("unelevated no-caps")
        images = table([
            {"headerName": "Name", "field": "name"},
            {"headerName": "Status", "field": "status", "maxWidth": 140, ":cellRenderer": "statusRenderer"},
            {"headerName": "Progress", "field": "progress", "minWidth": 220, ":cellRenderer": "progressRenderer",
             "sortable": False, "filter": False},
            {"headerName": "Size", "field": "display_size", "maxWidth": 120},
        ], row_key="row_id")
    images.classes("clickable-grid")
    live = LiveRows(images, "row_id")
    # Dialogs opened from grid clicks must not be built inside the grid element.
    dialogs = ui.element("div")
    state = {"images": [], "imports": []}

    async def refresh():
        state["images"], state["imports"] = await asyncio.gather(
            request("GET", "/v1/images"), request("GET", "/v1/images/imports"))
        live.show(image_rows(state["images"], state["imports"]))

    async def safe_refresh():
        try:
            await refresh()
        except Exception as error:
            notify_error(error)

    def open_import(reference="", name=""):
        with dialogs, ui.dialog() as dialog, ui.card().classes("detail-dialog import-dialog"):
            with ui.row().classes("items-center w-full"):
                ui.label("Import Docker image").classes("section-title")
                ui.space()
                ui.button(icon="close", on_click=dialog.close).props("flat dense")
            ui.label("Pull a linux/amd64 image and convert it to a microVM root filesystem. "
                     "The image needs /usr/bin/python3 for the guest agent. "
                     "The import keeps running in the background.").classes("text-sm muted")
            docker_reference = ui.input("Docker image", value=reference,
                                        placeholder="ghcr.io/acme/browser:latest").classes("w-full")
            docker_name = ui.input("Image name", value=name, placeholder="browser").classes("w-full")
            with ui.row().classes("w-full no-wrap"):
                docker_username = ui.input("Username", placeholder="Optional").classes("grow")
                docker_password = ui.input("Password", placeholder="Optional") \
                    .props("type=password").classes("grow")
            status = ui.label().classes("text-sm status-error")
            with ui.row().classes("w-full justify-end"):
                ui.button("Cancel", on_click=dialog.close).props("flat no-caps")
                submit = ui.button("Import", icon="download").props("unelevated no-caps")

        async def start():
            image_reference = docker_reference.value.strip()
            if not image_reference:
                return status.set_text("Docker image is required")
            image_name = docker_name.value.strip() \
                or image_reference.rsplit("/", 1)[-1].replace(":", "-")
            username = docker_username.value.strip()
            password = docker_password.value
            if bool(username) != bool(password):
                return status.set_text("Username and password must be provided together")
            submit.disable()
            try:
                await request("POST", "/v1/images/imports",
                              json={"name": image_name, "reference": image_reference,
                                    "username": username or None, "password": password or None})
                dialog.close()
                ui.notify(f"Importing {image_name}", type="positive")
                await safe_refresh()
            except Exception as error:
                status.set_text(str(error))
                submit.enable()

        submit.on_click(start)
        dialog.on("hide", dialog.delete)
        dialog.open()

    def show_import(job_id):
        with dialogs, ui.dialog() as dialog, ui.card().classes("detail-dialog"):
            with ui.row().classes("items-center w-full"):
                with ui.column().classes("gap-0"):
                    ui.label("Image import").classes("dialog-eyebrow")
                    title = ui.label().classes("dialog-title")
                pill = ui.label().classes("status-pill")
                ui.space()
                ui.button(icon="close", on_click=dialog.close).props("flat dense")
            stage = ui.label().classes("text-sm")
            bar = ui.linear_progress(value=0, show_value=False, size="8px", color="primary")
            error_box = ui.label().classes("error-block mono text-sm w-full")
            error_box.set_visibility(False)
            log = log_block()
            with ui.row().classes("w-full items-center"):
                remove = ui.button("Cancel import", icon="delete", color="negative").props("outline no-caps")
                ui.space()
                retry = ui.button("Retry", icon="refresh").props("outline no-caps")
                retry.set_visibility(False)
                ui.button("Close", on_click=dialog.close).props("flat no-caps")
            timer = ui.timer(1, lambda: load())
        job = {}

        async def load():
            try:
                job.update(await request("GET", f"/v1/images/imports/{job_id}"))
            except Exception as error:
                log.set_content(f"Unavailable: {error}")
                timer.cancel()
                return
            running = job["status"] == "running"
            status = "importing" if running else job["status"]
            title.set_text(f'{job["name"]} · {job["reference"]}')
            pill.set_text(status)
            pill.classes(replace=f"status-pill status-{status}")
            stage.set_text(import_detail(job) if running
                           else f'Failed while: {job["stage"]}' if job["status"] == "failed" else job["stage"])
            bar.set_visibility(running)
            if job.get("progress") is None:
                bar.props("indeterminate")
            else:
                bar.props(remove="indeterminate")
                bar.set_value(job["progress"])
            error_box.set_text(job.get("error") or "")
            error_box.set_visibility(bool(job.get("error")))
            if log.content != (job.get("log") or "(empty)"):
                log.set_content(job.get("log") or "(empty)")
            remove.set_text("Cancel import" if running else "Dismiss")
            retry.set_visibility(job["status"] == "failed")
            if not running:
                timer.cancel()

        async def do_remove():
            if job.get("status") == "running" and not await confirm(
                    f'Cancel importing {job["name"]}?', "The download and conversion stop.", "Cancel import"):
                return
            try:
                await request("DELETE", f"/v1/images/imports/{job_id}")
                dialog.close()
                await safe_refresh()
            except Exception as error:
                notify_error(error)

        def do_retry():
            dialog.close()
            open_import(job["reference"], job["name"])

        remove.on_click(do_remove)
        retry.on_click(do_retry)
        dialog.on("hide", dialog.delete)
        dialog.open()

    async def show_image(image_id):
        image = next((item for item in state["images"] if item["id"] == image_id), None)
        if not image:
            return
        job = next((item for item in state["imports"] if item["image"] == image_id), None)
        status = image_status(image)
        log = None
        with dialogs, ui.dialog() as dialog, ui.card().classes("detail-dialog"):
            with ui.row().classes("items-center w-full"):
                with ui.column().classes("gap-0"):
                    ui.label("Image").classes("dialog-eyebrow")
                    ui.label(image["name"]).classes("dialog-title")
                ui.label(status).classes(f"status-pill status-{status}")
                ui.space()
                ui.button(icon="close", on_click=dialog.close).props("flat dense")
            with ui.element("div").classes("detail-grid w-full"):
                detail_card("Size", size(image["size"]))
                detail_card("Nodes", f'On {image["nodes"]} node{"" if image["nodes"] == 1 else "s"} '
                                     "(nodes fetch the images their pools use)")
                detail_card("Source", job["reference"] if job else "", "mono")
                detail_card("ID", image["id"], "mono")
            with ui.element("div").classes("payload-grid"):
                detail_card("SHA-256", image["sha256"], "mono")
                if image.get("docker_source"):
                    detail_card("Docker image ID", image["docker_source"], "mono")
            if job:
                log = log_block("Import log")
            else:
                ui.label("No import log. Logs are kept until the controller restarts.") \
                    .classes("text-sm muted")
            with ui.row().classes("w-full items-center"):
                delete = ui.button("Delete", icon="delete", color="negative").props("outline no-caps")
                ui.space()
                ui.button("Close", on_click=dialog.close).props("flat no-caps")

        async def do_delete():
            if not await confirm(f'Delete {image["name"]}?',
                                 "The image is removed from every node.", "Delete"):
                return
            try:
                await request("DELETE", f'/v1/images/{image["id"]}')
                dialog.close()
                ui.notify(f'Deleted {image["name"]}', type="positive")
                await safe_refresh()
            except Exception as error:
                notify_error(error)

        delete.on_click(do_delete)
        dialog.on("hide", dialog.delete)
        dialog.open()
        if log:
            try:
                full = await request("GET", f'/v1/images/imports/{job["id"]}')
                log.set_content(full.get("log") or "(empty)")
            except Exception as error:
                log.set_content(f"Unavailable: {error}")

    async def open_row(event):
        row = event.args.get("data")
        if not row:
            return
        if row["kind"] == "import":
            show_import(row["row_id"])
        else:
            await show_image(row["row_id"])

    import_button.on_click(lambda: open_import())
    images.on("cellClicked", open_row, ["data"])
    on_page_open(safe_refresh, every=1)


@ui.page("/pools")
async def pools_page():
    with await layout("pools"):
        with ui.row().classes("toolbar"):
            ui.space()
            delete_button = ui.button("Delete", icon="delete", color="negative").props("outline no-caps")
            create_button = ui.button("Create pool", icon="add").props("unelevated no-caps")
        pools = table([
            {"headerName": "Name", "field": "label", "minWidth": 180},
            {"headerName": "Owner", "field": "owner", "minWidth": 130},
            {"headerName": "Image", "field": "image_name", "minWidth": 140},
            {"headerName": "CPU", "field": "cpu", "maxWidth": 90},
            {"headerName": "Memory MiB", "field": "memory_mib", "maxWidth": 125},
            {"headerName": "Disk MiB", "field": "disk_mib", "maxWidth": 110},
            {"headerName": "Timeout", "field": "timeout_secs", "maxWidth": 100},
            {"headerName": "Idle timeout", "field": "idle_timeout_secs", "maxWidth": 120},
            {"headerName": "Warm", "field": "warm_instances", "maxWidth": 90},
            {"headerName": "Max", "field": "max_instances", "maxWidth": 80},
            {"headerName": "Reuse", "field": "reuse", "maxWidth": 90},
            {"headerName": "Network", "field": "network", "maxWidth": 100},
            {"headerName": "Huge pages", "field": "huge_pages", "maxWidth": 120},
            {"headerName": "Ports", "field": "display_ports", "minWidth": 180},
            {"headerName": "Revision", "field": "revision", "maxWidth": 110},
            {"headerName": "Ready", "field": "ready", "maxWidth": 90},
        ], selection=True, row_key="name")
    # Dialogs must not be built inside the grid element.
    dialogs = ui.element("div")
    images_data = []

    async def refresh():
        nonlocal images_data
        data, images_data = await asyncio.gather(request("GET", "/v1/pools"), request("GET", "/v1/images"))
        image_names = {item["id"]: item["name"] for item in images_data}
        set_rows(pools, [{**pool, "label": pool.get("display_name") or pool["name"],
                          "owner": owner_label(pool["managed_by"]) if pool.get("managed_by") else "Manual",
                          "image_name": image_names.get(pool["image"], pool["image"][:8]),
                          "cpu": pool["cpu_millis"] / 1000,
                          "display_ports": ", ".join(
                              f'{port["name"]}={port["host_port"] or "*"}:{port["guest_port"]}/{port["protocol"]}'
                              for port in pool.get("ports", [])) or "—"}
                         for pool in sorted(data, key=lambda pool: (bool(pool.get("managed_by")),
                                                                    pool.get("managed_by") or "",
                                                                    pool.get("display_name") or pool["name"]))])

    async def safe_refresh():
        try:
            await refresh()
        except Exception as error:
            notify_error(error)

    def open_create():
        with dialogs, ui.dialog() as dialog, ui.card().classes("detail-dialog"):
            with ui.row().classes("items-center w-full"):
                ui.label("Create VM pool").classes("section-title")
                ui.space()
                ui.button(icon="close", on_click=dialog.close).props("flat dense")
            ui.label("A set of identical microVMs from one image. "
                     "Plugins create and own their pools; use this for pools of your own.") \
                .classes("text-sm muted")
            with ui.row().classes("w-full no-wrap"):
                name = ui.input("Name").classes("grow")
                image = ui.select({item["id"]: item["name"] for item in images_data if item["compatible"]},
                                  label="Image").classes("grow")
            with ui.row().classes("w-full no-wrap"):
                cpu = ui.number("CPU cores", min=0.01, step=0.05).classes("grow")
                memory = ui.number("Memory MiB", min=64, step=64).classes("grow")
                disk = ui.number("Disk MiB", min=64, step=64).classes("grow")
            with ui.row().classes("w-full no-wrap"):
                timeout = ui.number("Timeout sec", min=1).classes("grow")
                idle_timeout = ui.number("Idle timeout sec", min=0).classes("grow")
            with ui.row().classes("w-full no-wrap"):
                warm = ui.number("Warm instances", min=0).classes("grow")
                maximum = ui.number("Max instances", min=1).classes("grow")
            ports = ui.input("Ports", placeholder="vnc=5900, cdp=9222").classes("w-full")
            with ui.row().classes("w-full"):
                reuse = ui.switch("Reuse VMs", value=True)
                networking = ui.switch("Networking", value=True)
            status = ui.label().classes("text-sm status-error")
            with ui.row().classes("w-full justify-end"):
                ui.button("Cancel", on_click=dialog.close).props("flat no-caps")
                submit = ui.button("Create", icon="add").props("unelevated no-caps")

        async def create():
            numbers = (cpu, memory, disk, timeout, idle_timeout, warm, maximum)
            if not name.value or not image.value or any(field.value is None for field in numbers):
                return status.set_text("Fill in every field. Only Ports is optional.")
            submit.disable()
            try:
                await request("POST", "/v1/pools", json={
                    "name": name.value, "image": image.value, "warm_instances": int(warm.value),
                    "max_instances": int(maximum.value), "cpu_millis": round(float(cpu.value) * 1000),
                    "memory_mib": int(memory.value), "disk_mib": int(disk.value),
                    "timeout_secs": int(timeout.value), "idle_timeout_secs": int(idle_timeout.value),
                    "reuse": reuse.value, "network": networking.value,
                    "ports": parse_ports(ports.value),
                })
                dialog.close()
                ui.notify(f"Created pool {name.value}", type="positive")
                await safe_refresh()
            except Exception as error:
                status.set_text(str(error))
                submit.enable()

        submit.on_click(create)
        dialog.on("hide", dialog.delete)
        dialog.open()

    async def delete_selected():
        selected = await pools.get_selected_row()
        if not selected:
            return ui.notify("Select a pool first", type="warning")
        if selected.get("managed_by"):
            return ui.notify(f'{selected["label"]} belongs to the {owner_label(selected["managed_by"])}; '
                             "remove it there", type="warning")
        with dialogs:
            if not await confirm("Delete pool", f'Delete {selected["label"]}? This cannot be undone.', "Delete"):
                return
        try:
            await request("DELETE", f'/v1/pools/{quote(selected["name"], safe="")}')
            await refresh()
        except Exception as error:
            notify_error(error)

    create_button.on_click(open_create)
    delete_button.on_click(delete_selected)
    on_page_open(safe_refresh)


def install_dialog(on_installed):
    state = {"upload": None}
    with ui.dialog().props("persistent") as dialog, ui.card().classes("detail-dialog"):
        with ui.row().classes("items-center w-full"):
            ui.label("Install plugin").classes("section-title")
            ui.space()
            close_button = ui.button(icon="close", on_click=dialog.close).props("flat dense")
        step = ui.label("1. Choose the plugin's .tar.gz archive").classes("text-sm muted")
        review = ui.column().classes("w-full gap-1")
        log = ui.code("").classes("json-code w-full")
        log.set_visibility(False)
        with ui.row().classes("w-full items-center"):
            status = ui.label().classes("text-sm muted")
            ui.space()
            install_button = ui.button("Install", icon="download_done").props("unelevated no-caps color=primary")
            install_button.set_visibility(False)

        async def uploaded(event):
            name, data = event.file.name, await event.file.read()
            status.set_text(f"Checking {name}…")
            review.clear()
            try:
                staged = await request("POST", "/v1/plugins/uploads", content=data,
                                       headers={"Content-Type": "application/gzip"}, timeout=None)
            except Exception as error:
                status.set_text(f"This archive cannot be installed: {error}")
                return
            state["upload"] = staged["upload"]
            manifest = staged["manifest"]
            installed = staged.get("installed_version")
            step.set_text("2. Review the plugin, then install it")
            with review:
                with ui.element("div").classes("detail-grid"):
                    for label, value in (
                        ("Plugin", manifest["name"]),
                        ("Version", f'{installed} → {manifest["version"]}' if installed
                         else manifest["version"]),
                        ("Adds GUI page", "Yes" if manifest.get("gui") else "No"),
                        ("Files for microVMs", manifest.get("guest") or "None"),
                    ):
                        with ui.element("div").classes("detail-card"):
                            ui.label(label).classes("detail-label")
                            ui.label(value).classes("detail-value")
                if manifest.get("description"):
                    ui.label(manifest["description"]).classes("text-sm")
                ui.label(f'Runs: {" ".join(manifest["run"])}').classes("text-xs mono muted")
                if manifest.get("install"):
                    ui.label(f'Install step: {" ".join(manifest["install"])}').classes("text-xs mono muted")
                ui.label("Plugins run with the controller's permissions. Only install plugins you trust.") \
                    .classes("text-xs muted")
            if not staged.get("install_enabled", True):
                status.set_text("Plugin installation is disabled on this controller.")
                return
            status.set_text("Ready to install" if not installed else
                            ("Reinstall the same version" if installed == manifest["version"]
                             else f"Update from {installed}"))
            install_button.set_visibility(True)

        async def install():
            install_button.disable()
            close_button.disable()
            upload.disable()
            status.set_text("Installing… this can take a few minutes if dependencies are downloaded")
            try:
                result = await request("POST", f'/v1/plugins/uploads/{state["upload"]}/install',
                                       timeout=None)
                status.set_text(f'Installed {result["plugin"]["name"]} {result["plugin"]["version"]}')
                log.set_content(result.get("log") or "")
                install_button.set_visibility(False)
                await on_installed()
            except Exception as error:
                status.set_text("Install failed")
                log.set_content(str(error))
            finally:
                log.set_visibility(True)
                close_button.enable()
                upload.enable()
                install_button.enable()

        upload = ui.upload(on_upload=uploaded, auto_upload=True, max_files=1,
                           label="Drop a plugin .tar.gz here or click to browse") \
            .props('accept=".tar.gz,.tgz,application/gzip" flat bordered').classes("w-full")
        upload.move(target_index=2)
        install_button.on_click(install)
    return dialog


@ui.page("/plugins")
async def plugins_page():
    with await layout("plugins"):
        with ui.row().classes("toolbar"):
            ui.label("Plugins add workload types to this cluster. Click a plugin to manage it.") \
                .classes("text-sm muted")
            ui.space()
            install_button = ui.button("Install plugin", icon="add").props("unelevated no-caps color=primary")
        plugins = table([
            {"headerName": "Plugin", "field": "name", "minWidth": 140},
            {"headerName": "Version", "field": "version", "maxWidth": 120},
            {"headerName": "Status", "field": "status", "maxWidth": 130, ":cellRenderer": "statusRenderer"},
            {"headerName": "Enabled", "field": "enabled_text", "maxWidth": 110},
            {"headerName": "Previous", "field": "previous", "maxWidth": 120},
            {"headerName": "Installed", "field": "installed", "tooltipField": "installed_at"},
            {"headerName": "Description", "field": "description", "minWidth": 260},
        ], selection=True, row_key="name")
    live = LiveRows(plugins, "name")

    async def refresh():
        data = await request("GET", "/v1/plugins")
        live.show([{**plugin, "previous": plugin.get("previous_version") or "—",
                    "enabled_text": "Yes" if plugin["enabled"] else "No",
                    "installed": ago(plugin["installed_at_ms"]),
                    "installed_at": stamp(plugin["installed_at_ms"])} for plugin in data])

    async def installed():
        await refresh()
        ui.navigate.reload()

    async def manage(event):
        plugin = event.args.get("data")
        if not plugin:
            return
        name = plugin["name"]
        with ui.dialog() as dialog, ui.card().classes("detail-dialog"):
            with ui.row().classes("items-center w-full"):
                ui.label(f'{name} {plugin["version"]}').classes("section-title")
                ui.label(plugin["status"]).classes(f'status-pill status-{plugin["status"]}')
                ui.space()
                ui.button(icon="close", on_click=dialog.close).props("flat dense")
            if plugin.get("message"):
                ui.label(plugin["message"]).classes("mono text-sm")
            ui.label("Recent log").classes("section-title")
            log = ui.code("Loading…").classes("json-code w-full")
            keep_data = ui.checkbox("Keep the plugin's data when removing it", value=True)
            status = ui.label().classes("text-sm muted")
            with ui.row().classes("w-full items-center"):
                remove_button = ui.button("Remove", icon="delete", color="negative").props("outline no-caps")
                ui.space()
                if plugin.get("previous_version"):
                    rollback_button = ui.button(f'Roll back to {plugin["previous_version"]}',
                                                icon="history").props("outline no-caps color=orange")
                else:
                    rollback_button = None
                toggle_button = ui.button("Disable" if plugin["enabled"] else "Enable",
                                          icon="pause" if plugin["enabled"] else "play_arrow") \
                    .props("unelevated no-caps color=primary")

        async def act(method, path, done):
            status.set_text("Working…")
            try:
                await request(method, path, timeout=None)
                dialog.close()
                ui.notify(done, type="positive")
                await installed()
            except Exception as error:
                status.set_text(str(error))

        toggle_button.on_click(lambda: act(
            "POST", f'/v1/plugins/{quote(name, safe="")}/{"disable" if plugin["enabled"] else "enable"}',
            f'{"Disabled" if plugin["enabled"] else "Enabled"} {name}'))
        if rollback_button:
            rollback_button.on_click(lambda: act(
                "POST", f'/v1/plugins/{quote(name, safe="")}/rollback', f"Rolled back {name}"))
        remove_button.on_click(lambda: act(
            "DELETE", f'/v1/plugins/{quote(name, safe="")}?keep_data={str(keep_data.value).lower()}',
            f"Removed {name}"))
        dialog.open()
        try:
            response = await client.get(f'/v1/plugins/{quote(name, safe="")}/log')
            log.set_content(response.text or "(empty)")
        except Exception as error:
            log.set_content(f"Unavailable: {error}")

    install_button.on_click(lambda: install_dialog(installed).open())
    plugins.classes("clickable-grid").on("cellClicked", manage, ["data"])

    async def safe_refresh():
        try:
            await refresh()
        except Exception as error:
            notify_error(error)

    on_page_open(safe_refresh, every=2)


@ui.page("/plugin/{name}")
async def plugin_page(name: str):
    with await layout(f"plugin-{name}"):
        ui.element("iframe").props(f'src="/plugins/{quote(name, safe="")}/gui/"') \
            .classes("plugin-frame")


@ui.page("/vms")
async def vms_page():
    with await layout("vms"):
        vms = table([
            {"headerName": "Status", "field": "status", "maxWidth": 120, ":cellRenderer": "statusRenderer"},
            {"headerName": "Owner", "field": "resource", "minWidth": 150},
            {"headerName": "Pool", "field": "pool_name", "minWidth": 150},
            {"headerName": "Node", "field": "node_name"},
            {"headerName": "Guest IP", "field": "guest_ip", "cellClass": "mono", "minWidth": 130},
            {"headerName": "Published ports", "field": "published_ports", ":cellRenderer": "portsRenderer",
             "minWidth": 360, "autoHeight": True, "sortable": False, "filter": False},
            {"headerName": "CPU", "field": "cpu", "maxWidth": 110},
            {"headerName": "Memory", "field": "memory", "maxWidth": 130},
            {"headerName": "PID", "field": "pid", "maxWidth": 100},
        ], row_key="id")
    live = LiveRows(vms, "id")

    async def refresh():
        try:
            data, pools = await asyncio.gather(
                request("GET", "/v1/vms"), request("GET", "/v1/pools")
            )
            pools = {pool["name"]: pool for pool in pools}
            rows = [{
                "id": vm["id"],
                "status": vm["status"],
                "resource": owner_label(pools.get(vm["pool"], {}).get("managed_by")),
                "pool_name": pools.get(vm["pool"], {}).get("display_name") or vm["pool"],
                "node_name": vm["node_name"],
                "guest_ip": vm.get("guest_ip") or "—",
                "published_ports": vm.get("ports", []),
                "port_host": vm.get("node_address") or vm["node_name"],
                "cpu": f'{vm["cpu_millis"] / 1000:g} cores',
                "memory": f'{vm["memory_mib"]} MiB',
                "pid": vm["pid"] or "—",
            } for vm in data]
            live.show(rows)
        except Exception as error:
            notify_error(error)

    on_page_open(refresh, every=1)


KEY_EXPIRY = {"Never": None, "30 days": 30, "90 days": 90, "1 year": 365}


def key_status(key):
    if not key["enabled"]:
        return "disabled"
    if key.get("expires_at_ms") and key["expires_at_ms"] <= time.time() * 1000:
        return "expired"
    return "active"


def scope_label(scope, plugins):
    if scope == "*":
        return "Everything"
    if scope == "core":
        return "Core"
    label = title(scope)
    return label if scope in plugins else f"{label} (removed)"


def scope_picker(plugins, selected=()):
    """Checkboxes for a key's scopes; returns a function that reads the choice."""
    selected = set(selected)
    everything = ui.checkbox("Everything: the core and every plugin, including ones installed later",
                             value="*" in selected)
    with ui.column().classes("gap-0 pl-6") as specific:
        boxes = {"core": ui.checkbox("Core API (/v1)", value="core" in selected)}
        for name in sorted(set(plugins) | (selected - {"*", "core"})):
            boxes[name] = ui.checkbox(f'{scope_label(name, plugins)} plugin (/plugins/{name})',
                                      value=name in selected)
    specific.bind_visibility_from(everything, "value", backward=lambda value: not value)
    return lambda: ["*"] if everything.value else [name for name, box in boxes.items() if box.value]


def show_new_key(key, title):
    """The full key is shown once; the controller keeps only its hash."""
    with ui.dialog().props("persistent") as dialog, ui.card().classes("detail-dialog"):
        ui.label(title).classes("section-title")
        ui.label("Copy it now. It is not shown again.").classes("text-sm muted")
        ui.input("API key", value=key["key"]).props("readonly").classes("w-full mono")
        example = (f'curl -H "Authorization: Bearer {key["key"]}" '
                   f'{(PUBLIC_CONTROLLER or "http://<controller>:7070").rstrip("/")}/v1/pools')
        ui.code(example, language="bash").classes("json-code w-full")
        with ui.row().classes("w-full justify-end"):
            ui.button("Copy key", icon="content_copy",
                      on_click=lambda: (copy_text(key["key"]), notify_info("Key copied"))) \
                .props("outline no-caps")
            ui.button("Done", on_click=dialog.close).props("unelevated no-caps color=primary")
    dialog.open()


@ui.page("/keys")
async def keys_page():
    with await layout("keys"):
        with ui.row().classes("toolbar"):
            ui.label("Every call to the public API needs a key: Authorization: Bearer <key>. "
                     "A key opens the core API, chosen plugins, or everything. Click a key to manage it.") \
                .classes("text-sm muted")
            ui.space()
            create_button = ui.button("Create key", icon="add").props("unelevated no-caps color=primary")
        keys = table([
            {"headerName": "Name", "field": "name", "minWidth": 160},
            {"headerName": "Key", "field": "shown", "minWidth": 150},
            {"headerName": "Access", "field": "access", "minWidth": 220},
            {"headerName": "Status", "field": "status", "maxWidth": 130, ":cellRenderer": "statusRenderer"},
            {"headerName": "Last used", "field": "last_used", "minWidth": 150},
            {"headerName": "Expires", "field": "expires", "minWidth": 190},
            {"headerName": "Created", "field": "created", "tooltipField": "created_at", "minWidth": 150},
        ], selection=True, row_key="id")
    live = LiveRows(keys, "id")
    state = {"keys": [], "plugins": []}

    async def refresh():
        try:
            state["keys"], plugins = await asyncio.gather(
                request("GET", "/v1/keys"), request("GET", "/v1/plugins"))
            state["plugins"] = [plugin["name"] for plugin in plugins]
            live.show([{
                "id": key["id"], "name": key["name"], "shown": f'{key["prefix"]}…',
                "access": ", ".join(scope_label(scope, state["plugins"]) for scope in key["scopes"]),
                "status": key_status(key),
                "last_used": ago(key["last_used_at_ms"]) if key.get("last_used_at_ms") else "Never",
                "expires": stamp(key["expires_at_ms"]) if key.get("expires_at_ms") else "Never",
                "created": ago(key["created_at_ms"]),
                "created_at": stamp(key["created_at_ms"]),
            } for key in state["keys"]])
        except Exception as error:
            notify_error(error)

    def create():
        with ui.dialog() as dialog, ui.card().classes("detail-dialog"):
            with ui.row().classes("items-center w-full"):
                ui.label("Create API key").classes("section-title")
                ui.space()
                ui.button(icon="close", on_click=dialog.close).props("flat dense")
            name = ui.input("Name", placeholder="jobsites scraper").classes("w-full")
            expiry = ui.select(list(KEY_EXPIRY), label="Expires").classes("w-48")
            ui.label("Access").classes("section-title")
            scopes = scope_picker(state["plugins"])

            async def submit():
                if not expiry.value:
                    return ui.notify("Choose when the key expires", type="warning")
                expires = KEY_EXPIRY[expiry.value]
                try:
                    key = await request("POST", "/v1/keys", json={
                        "name": name.value or "",
                        "scopes": scopes(),
                        "expires_at_ms": int((time.time() + expires * 86400) * 1000) if expires else None,
                    })
                except Exception as error:
                    return notify_error(error)
                dialog.close()
                show_new_key(key, f'Created {key["name"]}')
                await refresh()

            with ui.row().classes("w-full justify-end"):
                ui.button("Cancel", on_click=dialog.close).props("flat no-caps")
                ui.button("Create", on_click=submit).props("unelevated no-caps color=primary")
        dialog.open()

    async def manage(event):
        row = event.args.get("data")
        key = next((item for item in state["keys"] if row and item["id"] == row["id"]), None)
        if not key:
            return
        path = f'/v1/keys/{key["id"]}'
        with ui.dialog() as dialog, ui.card().classes("detail-dialog"):
            with ui.row().classes("items-center w-full"):
                ui.label(key["name"]).classes("section-title")
                ui.label(key_status(key)).classes(f"status-pill status-{key_status(key)}")
                ui.space()
                ui.button(icon="close", on_click=dialog.close).props("flat dense")
            ui.label(f'{key["prefix"]}… · created {stamp(key["created_at_ms"])}').classes("mono text-sm muted")
            if key.get("previous_expires_at_ms"):
                ui.label(f'The previous key still works until {stamp(key["previous_expires_at_ms"])}.') \
                    .classes("text-sm muted")
            name = ui.input("Name", value=key["name"]).classes("w-full")
            enabled = ui.switch("Enabled", value=key["enabled"])
            ui.label("Access").classes("section-title")
            scopes = scope_picker(state["plugins"], key["scopes"])
            with ui.row().classes("items-end w-full"):
                grace = ui.number("Old key keeps working for", value=0, min=0, step=5, precision=0,
                                  suffix="minutes").classes("w-64")
                rotate_button = ui.button("Rotate", icon="autorenew").props("outline no-caps")

            async def save_key():
                try:
                    await request("PATCH", path, json={
                        "name": name.value or "", "scopes": scopes(), "enabled": enabled.value})
                    dialog.close()
                    ui.notify(f'Saved {name.value}', type="positive")
                    await refresh()
                except Exception as error:
                    notify_error(error)

            async def rotate():
                if not await confirm(f'Rotate {key["name"]}?',
                                     "Programs using this key need the new one.", "Rotate"):
                    return
                try:
                    rotated = await request("POST", f"{path}/rotate",
                                            json={"grace_minutes": int(grace.value or 0)})
                except Exception as error:
                    return notify_error(error)
                dialog.close()
                show_new_key(rotated, f'Rotated {rotated["name"]}')
                await refresh()

            async def delete():
                if not await confirm(f'Delete {key["name"]}?',
                                     "Programs using this key stop working at once.", "Delete"):
                    return
                try:
                    await request("DELETE", path)
                    dialog.close()
                    ui.notify(f'Deleted {key["name"]}', type="positive")
                    await refresh()
                except Exception as error:
                    notify_error(error)

            rotate_button.on_click(rotate)
            with ui.row().classes("w-full items-center"):
                ui.button("Delete", icon="delete", color="negative", on_click=delete).props("outline no-caps")
                ui.space()
                ui.button("Cancel", on_click=dialog.close).props("flat no-caps")
                ui.button("Save", on_click=save_key).props("unelevated no-caps color=primary")
        dialog.open()

    create_button.on_click(create)
    keys.on("cellClicked", manage, ["data"])
    on_page_open(refresh, every=5)


@ui.page("/settings")
async def settings_page():
    content = await layout("settings")

    async def load():
        try:
            with content:
                await settings_cards()
        except Exception as error:
            notify_error(error)

    on_page_open(load)


async def settings_cards():
    storage = await request("GET", "/v1/settings/storage")
    with ui.card().classes("panel"):
        ui.label("Task storage").classes("section-title")
        ui.label("Completed tasks are a temporary buffer and may be evicted early when full.") \
            .classes("text-sm muted")
        with ui.row().classes("items-end w-full"):
            retention = ui.number("Retention", value=storage["retention_hours"],
                                  min=1, max=24, suffix="hours").classes("w-48")
            limit = ui.number("Maximum storage", value=storage["max_storage_bytes"] / 1024**3,
                              min=.1, step=.1, suffix="GiB").classes("w-56")
            save_storage = ui.button("Save", icon="save").props("unelevated no-caps color=primary")
        usage = ui.label(
            f'{size(storage["used_storage_bytes"])} used of {size(storage["max_storage_bytes"])}'
        ).classes("text-sm muted")

        async def update_storage():
            save_storage.disable()
            try:
                updated = await request("PUT", "/v1/settings/storage", json={
                    "retention_hours": int(retention.value),
                    "max_storage_bytes": round(float(limit.value) * 1024**3),
                })
                usage.text = (
                    f'{size(updated["used_storage_bytes"])} used of '
                    f'{size(updated["max_storage_bytes"])}'
                )
                ui.notify("Storage settings saved", type="positive")
            except Exception as error:
                notify_error(error)
            finally:
                save_storage.enable()

        save_storage.on_click(update_storage)
    with ui.card().classes("panel"):
        ui.label("Join nodes").classes("section-title")
        ui.label("Generate a single-use command for an existing Scraperack installation.") \
            .classes("text-sm muted")
        with ui.row().classes("items-end w-full"):
            controller_url = ui.input(
                "Controller URL",
                value=app.storage.general.get("public_controller", PUBLIC_CONTROLLER),
                placeholder="http://scraperack.example.com:7070",
            ).classes("grow")
            node_name = ui.input("Node name", placeholder="Defaults to its hostname").classes("w-64")
            generate = ui.button("Generate command", icon="add_link").props(
                "unelevated no-caps color=primary"
            )
        command = ui.textarea("Join command").props("readonly rows=3").classes("w-full")
        command.set_visibility(False)
        with ui.row().classes("items-center w-full"):
            join_status = ui.label().classes("text-sm muted")
            ui.space()
            copy = ui.button("Copy", icon="content_copy").props("outline no-caps")
            copy.set_visibility(False)
        current = {"id": None, "expires": 0}

        async def create_token():
            url = controller_url.value.strip().rstrip("/")
            if not url.startswith(("http://", "https://")):
                return ui.notify("Enter a complete HTTP or HTTPS controller URL", type="warning")
            generate.disable()
            try:
                token = await request("POST", "/v1/join-tokens")
                parts = ["sudo scraperack join", "--controller", shlex.quote(url),
                         "--token", shlex.quote(token["token"])]
                if node_name.value.strip():
                    parts.extend(("--name", shlex.quote(node_name.value.strip())))
                command.value = " ".join(parts)
                command.set_visibility(True)
                copy.set_visibility(True)
                current.update(id=token["id"], expires=token["expires_at_ms"])
                app.storage.general["public_controller"] = url
            except Exception as error:
                notify_error(error)
            finally:
                generate.enable()

        async def token_status():
            if not current["id"]:
                return
            try:
                token = await request("GET", f'/v1/join-tokens/{current["id"]}')
                if token["status"] == "pending":
                    remaining = max(0, (token["expires_at_ms"] - int(time.time() * 1000)) // 1000)
                    join_status.text = f'Pending · expires in {remaining // 60}:{remaining % 60:02d}'
                else:
                    join_status.text = token["status"].title()
                    current["id"] = None
            except Exception as error:
                join_status.text = f"Unavailable: {error}"

        generate.on_click(create_token)
        copy.on_click(lambda: copy_text(command.value))
        ui.timer(1, token_status)
    with ui.card().classes("panel"):
        ui.label("Display timezone").classes("section-title")
        ui.label("Every date and time in the GUI and in plugin pages uses this timezone.")                 .classes("text-sm muted")
        try:
            display.update(await request("GET", "/v1/settings/timezone"))
        except Exception as error:
            notify_error(error)
        zone = ui.select(sorted(available_timezones()), value=display["timezone"],
                         label="Timezone", with_input=True).classes("w-80")
        clock = ui.label().classes("text-sm mono")

        def update_clock():
            clock.text = datetime.now(ZoneInfo(display["timezone"])).strftime("%Y-%m-%d %H:%M:%S %Z")

        async def save_timezone():
            if not zone.value or zone.value == display["timezone"]:
                return
            try:
                display.update(await request("PUT", "/v1/settings/timezone",
                                             json={"timezone": zone.value}))
                ui.notify(f"Timezone set to {zone.value}", type="positive")
            except Exception as error:
                notify_error(error)
            update_clock()

        zone.on_value_change(save_timezone)
        update_clock()
        ui.timer(1, update_clock)
    with ui.card().classes("panel"):
        ui.label("Controller").classes("section-title")
        ui.label(CONTROLLER).classes("mono")
        status = ui.label("Checking…").classes("text-sm muted")
        try:
            health = await request("GET", "/health")
            status.text = "Connected" if health.get("ok") else "Unexpected response"
            status.classes("status-ready")
        except Exception as error:
            status.text = f"Unavailable: {error}"
            status.classes("status-error")
        ui.separator()
        ui.label("The controller URL is set with SCRAPERACK_URL when the GUI service starts.") \
            .classes("text-sm muted")


if __name__ in {"__main__", "__mp_main__"}:
    ui.run(host="0.0.0.0", port=int(os.getenv("SCRAPERACK_GUI_PORT", "8080")), title="Scraperack",
           favicon=BRAND_DIR / "logo.svg", storage_secret="cibaejmi", dark=True, reload=True, show=False)
