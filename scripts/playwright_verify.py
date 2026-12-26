"""Verify the dashboard in Chromium, optionally against two local Mosquitto brokers."""

import argparse
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from contextlib import ExitStack
from pathlib import Path

from playwright.sync_api import Browser, Page, expect, sync_playwright

ROOT = Path(__file__).resolve().parents[1]


def free_port() -> int:
    """Reserve and release a loopback port for an isolated test listener."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def stop(process: subprocess.Popen) -> None:
    """Reap a test process and close its inherited resources."""
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=8)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def launch(stack: ExitStack, command: list[str], *, env=None):
    """Start a child process and keep the output available for diagnostics."""
    logfile = stack.enter_context(tempfile.TemporaryFile(mode="w+"))
    process = subprocess.Popen(command, cwd=ROOT, env=env, stdout=logfile, stderr=logfile)
    stack.callback(stop, process)

    def check():
        if process.poll() is not None:
            logfile.seek(0)
            raise RuntimeError(logfile.read())

    return process, check


def wait_for_listener(port: int, check) -> None:
    """Wait for a test broker to accept TCP connections."""
    for _ in range(80):
        check()
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=.2):
                return
        except OSError:
            time.sleep(.1)
    raise RuntimeError("Test broker did not start")


def start_broker(stack: ExitStack, config: Path, port: int) -> subprocess.Popen:
    """Launch one test broker and wait until it is reachable."""
    process, check = launch(stack, ["mosquitto", "-c", str(config)])
    wait_for_listener(port, check)
    return process


def add_broker(page: Page, name: str, port: int, credentials: bool = False) -> None:
    """Set a broker endpoint through the browser form."""
    page.locator("#open-broker").click()
    page.get_by_label("Display name (optional)").fill(name)
    page.get_by_label("Hostname or IP").fill("127.0.0.1")
    page.get_by_label("MQTT port").fill(str(port))
    if credentials:
        page.get_by_label("Authentication").select_option("credentials")
        page.get_by_label("Username", exact=True).fill("fixture")
        page.get_by_label("Password", exact=True).fill("fixture-only")
    page.get_by_role("dialog", name="Add broker").get_by_role(
        "button", name="Start monitoring", exact=True,
    ).click()
    expect(page.locator("#broker-name")).to_have_text(name)
    expect(page.locator("#broker-dialog")).not_to_be_visible()


def check_settings(page: Page) -> None:
    """Verify preview rollback, saving, and safe rendering through the foundation."""
    settings = page.get_by_role("button", name="Settings", exact=True)
    settings.click()
    expect(page.get_by_label("App Name")).to_be_enabled()
    page.get_by_label("Theme").select_option("light")
    expect(page.locator("html")).to_have_attribute("data-theme", "light")
    page.keyboard.press("Escape")
    expect(settings).to_be_focused()
    expect(page.locator("html")).to_have_attribute("data-theme", "dark")
    settings.click()
    expect(page.get_by_label("App Name")).to_be_enabled()
    page.get_by_label("App Name").fill("<script>Fixture</script>")
    page.get_by_role("button", name="Save general").click()
    expect(page.locator("#pane-general .form-status")).to_have_text("Saved.")
    page.keyboard.press("Escape")
    page.reload()
    expect(page.locator("[data-app-name]")).to_have_text("<script>Fixture</script>")
    assert page.locator('script:not([src]):not([type="application/json"])').count() == 0
    settings.click()
    expect(page.get_by_label("App Name")).to_be_enabled()
    page.get_by_label("App Name").fill("MQTT Scrutator")
    page.get_by_role("button", name="Save general").click()
    expect(page.locator("#pane-general .form-status")).to_have_text("Saved.")
    page.keyboard.press("Escape")


def set_voice_action(page: Page, action: str) -> None:
    """Configure browser announcements in the settings pane."""
    page.get_by_role("button", name="Settings", exact=True).click()
    page.get_by_role("tab", name="Voice announcements").click()
    pane = page.get_by_role("tabpanel", name="Voice announcements")
    expect(pane.get_by_label("Condition", exact=True)).to_have_value("disconnect and reconnect")
    pane.get_by_label("Action", exact=True).select_option(action)
    pane.get_by_role("button", name="Save voice announcements").click()
    expect(pane.get_by_role("status")).to_have_text("Saved.")
    page.keyboard.press("Escape")
    expect(pane).not_to_be_visible()


def publish(port: int, topic: str, payload: str, *other: str) -> None:
    """Publish a disposable test message to an isolated loopback broker."""
    subprocess.run(
        ["mosquitto_pub", "-h", "127.0.0.1", "-p", str(port),
         "-t", topic, "-m", payload, *other], check=True, timeout=5,
    )


def check_live(page: Page, stack: ExitStack, root: Path) -> None:
    """Verify evidence from actual anonymous and password-protected brokers."""
    public_port, private_port = free_port(), free_port()
    config = root / "anonymous.conf"
    config.write_text(
        f"listener {public_port} 127.0.0.1\nallow_anonymous true\n"
        "sys_interval 1\nconnection_messages true\nlog_dest topic\n"
        "log_type notice\nlog_type information\nlog_type subscribe\nlog_type unsubscribe\n"
    )
    public = start_broker(stack, config, public_port)
    publish(public_port, "home/retained", "ready", "-r")
    secrets = root / "passwords"
    subprocess.run(
        ["mosquitto_passwd", "-b", "-c", str(secrets), "fixture", "fixture-only"],
        check=True, timeout=5,
    )
    private_config = root / "private.conf"
    private_config.write_text(
        f"listener {private_port} 127.0.0.1\nallow_anonymous false\n"
        f"password_file {secrets}\nsys_interval 1\n"
    )
    start_broker(stack, private_config, private_port)

    add_broker(page, "Anonymous fixture", public_port)
    expect(page.locator("#traffic-status")).to_have_text("Granted")
    expect(page.locator("#topic-rows")).to_contain_text("home/retained")
    expect(page.locator("#retained-total")).to_have_text("1 retained deliveries")
    expect(page.locator("#message-total")).to_have_text("0")
    expect(page.locator("#connected-clients")).to_have_text("1")
    add_broker(page, "Credential fixture", private_port, credentials=True)
    expect(page.locator("#traffic-status")).to_have_text("Granted")
    publish(private_port, "private/temperature", "24", "-u", "fixture", "-P", "fixture-only")
    expect(page.locator("#topic-rows")).to_contain_text("private/temperature")
    expect(page.locator(".observation-grid")).to_be_hidden()
    page.get_by_role("button", name="Anonymous fixture Connected").click()
    expect(page.locator("#topic-rows")).not_to_contain_text("private/temperature")
    launch(stack, ["mosquitto_sub", "-h", "127.0.0.1", "-p", str(public_port),
                   "-i", "fixture-reader", "-t", "home/#", "-W", "12"])
    expect(page.locator("#client-rows")).to_contain_text("fixture-reader")
    expect(page.locator("#client-rows")).to_contain_text("127.0.0.1")
    expect(page.locator("#subscription-rows")).to_contain_text("home/#")
    expect(page.locator("#client-activity")).to_be_visible()
    expect(page.locator("#subscription-activity")).to_be_visible()
    publish(public_port, "home/air", '<img src=x onerror="alert(1)">', "-q", "1")
    time.sleep(.2)
    publish(public_port, "home/air", '<img src=x onerror="alert(1)">', "-q", "1")
    expect(page.get_by_role("columnheader")).to_have_text(
        ["Topic", "Live / retained", "Typical gap", "Last seen"]
    )
    topic = page.get_by_role("button", name="home/air", exact=True)
    payload = page.locator("#payload-value")
    topic.focus()
    topic.press("Enter")
    expect(topic).to_have_attribute("aria-pressed", "true")
    expect(payload).to_contain_text('<img src=x')
    expect(payload.locator("img")).to_have_count(0)
    expect(page.locator("#message-total")).to_have_text("2")
    expect(page.locator("#trend .bar:not(.missing)").first).to_be_attached()
    expect(page.locator("#trend .bar")).to_have_count(120)
    expect(page.locator("#trend-start")).to_have_text("−600 s")
    expect(page.locator(".data-panel + .traffic-chart + .metrics")).to_be_visible()
    expect(page.locator(".connection-panel #connected-clients")).to_be_visible()
    publish(public_port, "West Garden/temperature", "20")
    prefixes = page.get_by_role("list", name="Observed Topics").get_by_role("listitem")
    expect(prefixes).to_have_text(["West Garden", "home"])
    search = page.get_by_role("searchbox", name="Search topics")
    search.fill("air")
    expect(page.locator("#topic-rows tr")).to_have_count(1)
    expect(prefixes).to_have_text(["West Garden", "home"])
    expect(search).to_be_focused()
    search.fill("")
    expect(page.locator("#topic-rows tr")).to_have_count(3)
    topic.focus()
    publish(public_port, "home/air", '{"sample":9007199254740993,"values":[1,2]}')
    expect(payload.locator(".json-key").first).to_have_text('"sample"')
    assert payload.text_content() == (
        '{\n\t"sample": 9007199254740993,\n\t"values": [\n\t\t1,\n\t\t2\n\t]\n}'
    )
    expect(topic).to_be_focused()
    expect(topic).to_have_attribute("aria-pressed", "true")
    expect(page.locator("#payload-meta")).to_contain_text("QoS 0")
    expect(page.locator("#topic-rows")).not_to_contain_text("9007199254740993")
    assert page.locator("#topic-payload").evaluate(
        "el => el.getBoundingClientRect().left >= "
        "document.querySelector('.table-scroll').getBoundingClientRect().right - 1"
    )
    desktop = page.viewport_size
    page.set_viewport_size({"width": 390, "height": 800})
    assert page.locator("#topic-payload").evaluate(
        "el => el.getBoundingClientRect().top >= "
        "document.querySelector('.table-scroll').getBoundingClientRect().bottom - 1"
    )
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    page.set_viewport_size(desktop)

    set_voice_action(page, "speak")
    # Hold the dashboard on a pre-outage snapshot until both transitions occurred.
    broker_list = "**/api/brokers"
    before_outage = page.request.get(page.url.rstrip("/") + "/api/brokers").json()
    page.route(broker_list, lambda route: route.fulfill(json=before_outage))
    stop(public)
    page.wait_for_function("""async () => {
        const brokers = await (await fetch('/api/brokers?verify=outage')).json();
        return brokers.some(broker => broker.name === 'Anonymous fixture'
            && broker.state === 'Retrying');
    }""", timeout=10000)
    start_broker(stack, config, public_port)
    page.wait_for_function("""async () => {
        const brokers = await (await fetch('/api/brokers?verify=recovery')).json();
        return brokers.some(broker => broker.name === 'Anonymous fixture'
            && broker.traffic === 'Granted');
    }""", timeout=15000)
    page.unroute(broker_list)
    expect(page.locator("#traffic-status")).to_have_text("Granted", timeout=15000)
    page.wait_for_function("""spoken.includes(
        'Broker disconnected: Anonymous fixture. Broker reconnected: Anonymous fixture'
    )""")
    set_voice_action(page, "off")

    # Selecting an already active broker reopens its filter settings.
    active = page.get_by_role("button", name="Anonymous fixture Connected")
    publish(public_port, "sensors/device/availability", "online", "-r", "-i", "device")
    publish(public_port, "sensors/device/status/heartbeat", "alive", "-i", "device")
    publish(public_port, "sensors/shared/availability", "online")
    expect(page.locator("#topic-rows")).to_contain_text("sensors/shared/availability")
    active.click()
    dialog = page.get_by_role("dialog", name="Edit broker filters")
    expect(dialog.get_by_label("MQTT topic filter")).to_have_value("#")
    expect(dialog.get_by_label("Hostname or IP")).to_be_hidden()
    dialog.get_by_label("MQTT topic filter").fill("sensors/#")
    hide_sensors = dialog.get_by_role("checkbox", name="Hide branch sensors", exact=True)
    sensors = dialog.locator(".topic-branch").filter(
        has=page.get_by_role("checkbox", name="Hide branch sensors", exact=True),
    )
    expect(sensors.locator("details")).not_to_have_attribute("open", "")
    sensors.locator("summary").click()
    dialog.get_by_role("checkbox", name="sensors/device/availability").check()
    dialog.get_by_role("checkbox", name="sensors/device/status/heartbeat").check()
    assert hide_sensors.evaluate("el => el.getBoundingClientRect().width <= 20")
    assert sensors.locator(".topic-choice-grid").evaluate(
        "el => getComputedStyle(el).gridTemplateColumns.split(' ').length === 2"
    )
    dialog.get_by_role("checkbox", name="sensors/shared/availability").check()
    dialog.get_by_role("button", name="Save filters").click()
    expect(dialog).not_to_be_visible()
    expect(active).to_be_focused()
    expect(page.locator("#traffic-filter")).to_have_text("sensors/#")
    expect(page.locator("#traffic-status")).to_have_text("Granted")
    publish(public_port, "home/ignored", "old subscription")
    publish(public_port, "sensors/device/availability", "online", "-r")
    publish(public_port, "sensors/device/status/heartbeat", "alive")
    publish(public_port, "sensors/shared/availability", "online")
    publish(public_port, "sensors/device/data", "25", "-i", "device")
    expect(page.locator("#topic-rows")).to_contain_text("sensors/device/data")
    expect(page.locator("#topic-rows tr")).to_have_count(1)
    expect(page.locator("#message-total")).to_have_text("1")
    expect(page.locator("#retained-total")).to_have_text("0 retained deliveries")
    page.get_by_role("button", name="Filters", exact=True).click()
    sensors.locator("summary").click()
    expect(dialog.get_by_role("checkbox", name="sensors/device/availability")).to_be_checked()
    expect(hide_sensors).to_have_js_property("indeterminate", True)
    expect(dialog.get_by_role("checkbox", name="sensors/shared/availability")).to_be_checked()
    page.keyboard.press("Escape")
    expect(page.get_by_role("button", name="Filters", exact=True)).to_be_focused()

    controls = page.get_by_role("group", name="Monitoring controls")
    controls.get_by_role("button", name="Pause monitoring").click()
    expect(page.get_by_role("button", name="Anonymous fixture Paused")).to_be_visible()
    publish(public_port, "sensors/device/paused", "ignored")
    controls.get_by_role("button", name="Start monitoring", exact=True).click()
    expect(active).to_be_visible()
    publish(public_port, "sensors/device/data", "26")
    expect(page.locator("#message-total")).to_have_text("2")
    expect(page.locator("#topic-rows tr")).to_have_count(1)
    controls.get_by_role("button", name="Restart monitoring").click()
    expect(page.locator("#message-total")).to_have_text("0")
    expect(page.locator("#topic-rows tr")).to_have_count(0)
    expect(page.locator("#traffic-filter")).to_have_text("sensors/#")
    page.get_by_role("button", name="Filters", exact=True).click()
    sensors.locator("summary").click()
    dialog.get_by_role("checkbox", name="sensors/shared/availability").uncheck()
    dialog.get_by_role("button", name="Save filters").click()
    expect(dialog).not_to_be_visible()
    publish(public_port, "sensors/shared/availability", "online")
    expect(page.locator("#topic-rows")).to_contain_text("sensors/shared/availability")

    long_topic = "sensors/" + "long-topic-" * 27
    publish(public_port, long_topic, "online")
    expect(page.get_by_text(long_topic, exact=True)).to_be_visible()
    desktop = page.viewport_size
    page.set_viewport_size({"width": 320, "height": 420})
    page.get_by_role("button", name="Filters", exact=True).click()
    sensors.locator("summary").click()
    expect(dialog.get_by_role("checkbox", name=long_topic)).to_be_visible()
    assert dialog.evaluate("el => el.scrollWidth <= el.clientWidth")
    body = dialog.locator(".broker-form-body")
    assert body.evaluate(
        "el => el.scrollWidth <= el.clientWidth && el.scrollHeight > el.clientHeight"
    )
    expect(dialog.get_by_role("button", name="Cancel")).to_be_in_viewport(ratio=1)
    expect(dialog.get_by_role("button", name="Save filters")).to_be_in_viewport(ratio=1)
    body.evaluate("el => { el.scrollTop = el.scrollHeight; }")
    expect(dialog.get_by_role("button", name="Save filters")).to_be_in_viewport(ratio=1)
    hide_sensors.check()
    expect(dialog.get_by_role("checkbox", name=long_topic)).to_be_disabled()
    dialog.get_by_label("MQTT topic filter").fill("#")
    dialog.get_by_role("button", name="Save filters").click()
    expect(dialog).not_to_be_visible()
    page.set_viewport_size(desktop)
    expect(page.locator("#traffic-status")).to_have_text("Granted")
    publish(public_port, "sensors/future/deep/reading", "hidden")
    publish(public_port, "sensors", "hidden")
    publish(public_port, "sensors-extra/data", "visible")
    expect(page.locator("#topic-rows")).to_contain_text("sensors-extra/data")
    expect(page.locator("#topic-rows tr")).to_have_count(1)
    page.get_by_role("button", name="Filters", exact=True).click()
    expect(hide_sensors).to_be_checked()
    hide_sensors.uncheck()
    sensors.locator("summary").click()
    expect(dialog.get_by_role("checkbox", name="sensors/device/availability")).to_be_checked()
    dialog.get_by_role("button", name="Save filters").click()
    expect(dialog).not_to_be_visible()
    publish(public_port, "sensors/future/deep/reading", "visible")
    expect(page.locator("#topic-rows")).to_contain_text("sensors/future/deep/reading")


def verify(browser: Browser, origin: str, stack: ExitStack, root: Path, args) -> None:
    """Exercise the normal dashboard entry point and responsive layout."""
    page = browser.new_page(viewport={"width": 1440, "height": 1000})
    errors = []
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.add_init_script("""(() => {
        window.spoken = [];
        window.SpeechSynthesisUtterance = class extends EventTarget {
            constructor(text) { super(); this.text = text; }
        };
        Object.defineProperty(window, 'speechSynthesis', {value: {
            getVoices: () => [],
            speak: utterance => {
                spoken.push(utterance.text);
                queueMicrotask(() => utterance.dispatchEvent(new Event('end')));
            },
            cancel: () => {},
        }});
    })()""")
    page.goto(origin)
    version = page.request.get(origin + "/openapi.json").json()["info"]["version"]
    brand_version = page.locator(".sidebar .brand [data-app-name] + .brand-version")
    expect(brand_version).to_have_text(version)
    expect(brand_version).to_be_visible()
    brand_title = page.locator(".sidebar .brand [data-app-name]")
    expect(brand_title).to_have_text("MQTT Scrutator")
    desktop = page.viewport_size
    for width in (1440, 1040, 800, 760, 600, 390, 320):
        page.set_viewport_size({"width": width, "height": 800})
        expect(brand_title).to_have_css("white-space", "nowrap")
        content, available = brand_title.evaluate("el => [el.scrollWidth, el.clientWidth]")
        assert content <= available, (
            f"Sidebar title needs {content}px at {width}px ({available}px available)"
        )
    page.set_viewport_size(desktop)
    header = page.locator(".topbar")
    expect(header.get_by_role("heading", name="Broker activity")).to_be_visible()
    subtitle = header.get_by_text("Live MQTT traffic, topic patterns, and broker telemetry.")
    expect(subtitle).to_be_visible()
    expect(header.get_by_text("Broker monitor")).to_have_count(0)
    expect(header.get_by_role("button")).to_have_count(0)
    sidebar = page.locator(".sidebar")
    settings = sidebar.get_by_role("button", name="Settings", exact=True)
    expect(settings).to_be_visible()
    expect(sidebar.get_by_text("WORKSPACE", exact=True)).to_have_count(0)
    expect(sidebar.get_by_role("link", name="Overview")).to_have_count(0)
    broker_actions = page.locator(".monitor-panel .broker-actions")
    expect(broker_actions.get_by_role("button")).to_have_text(["Add", "Filters", "Remove"])
    expect(broker_actions.get_by_role("button", name="Add", exact=True)).to_be_enabled()
    expect(broker_actions.get_by_role("button", name="Filters", exact=True)).to_be_disabled()
    expect(broker_actions.get_by_role("button", name="Remove", exact=True)).to_be_disabled()
    expect(page.get_by_role("heading", name="Connect your first broker")).to_be_visible()
    check_settings(page)
    if args.live_mqtt:
        check_live(page, stack, root)
    else:
        add_broker(page, "Offline fixture", free_port())
        expect(page.get_by_role("button", name="Offline fixture Retrying")).to_be_visible()
    if args.output_dir:
        page.screenshot(path=str(args.output_dir / "profiler-desktop.png"), full_page=True)
    for width in (390, 320):
        page.set_viewport_size({"width": width, "height": 800})
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
        expect(brand_version).to_be_visible()
        expect(settings).to_be_visible()
        settings.click()
        expect(page.get_by_label("App Name")).to_be_enabled()
        page.keyboard.press("Escape")
        expect(settings).to_be_focused()
        page.locator("#open-broker").click()
        assert page.locator("#broker-dialog").evaluate("el => el.scrollWidth <= el.clientWidth")
        page.keyboard.press("Escape")
        expect(page.locator("#open-broker")).to_be_focused()
        if width == 390 and args.output_dir:
            page.screenshot(path=str(args.output_dir / "profiler-mobile.png"), full_page=True)
    while page.locator("#broker-detail").is_visible():
        page.get_by_role("button", name="Remove", exact=True).click()
        expect(page.locator("#open-broker")).to_be_focused()
    expect(page.locator("#dashboard-empty")).to_be_visible()
    assert not errors, errors
    localized = browser.new_page(locale="es-MX")
    response = localized.goto(origin)
    assert response and response.headers["content-language"] == "es"
    expect(localized.locator("#open-broker")).to_have_text("Agregar")
    expect(localized.get_by_role("heading", name="Conecta tu primer servidor")).to_be_visible()


def main() -> None:
    """Start the normal application in temporary storage and verify the web UI."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live-mqtt", action="store_true")
    parser.add_argument("--chromium", help="Path to an existing Chromium executable")
    parser.add_argument("--output-dir", type=Path)
    args = parser.parse_args()
    if args.output_dir:
        args.output_dir.mkdir(parents=True, exist_ok=True)
    with ExitStack() as stack:
        root = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="mqtt-scrutator-")))
        port = free_port()
        origin = f"http://127.0.0.1:{port}"
        env = {key: value for key, value in os.environ.items() if not key.startswith("PWAF_")}
        env.update(
            PWAF_HTTP_PORT=str(port), PWAF_DATA_DIR=str(root / "data"),
            PYTHON_KEYRING_BACKEND="keyring.backends.fail.Keyring",
        )
        _, check = launch(stack, [sys.executable, "-m", "app"], env=env)
        for _ in range(100):
            check()
            try:
                with urllib.request.urlopen(origin + "/healthz", timeout=.5) as response:
                    if response.status == 200:
                        break
            except urllib.error.URLError:
                time.sleep(.1)
        else:
            raise RuntimeError("MQTT Scrutator readiness timed out")
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(executable_path=args.chromium)
            try:
                verify(browser, origin, stack, root, args)
            finally:
                browser.close()
    print("Playwright verified the MQTT Scrutator dashboard, accessibility and localization.")


if __name__ == "__main__":
    main()
