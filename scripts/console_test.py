"""Run against a local Compose instance. Only capture a disposable test fleet."""

import sys
from pathlib import Path

from playwright.sync_api import expect, sync_playwright

env = dict(line.split("=", 1) for line in Path(".env").read_text().splitlines() if "=" in line)
with sync_playwright() as p:
    browser = p.chromium.launch(channel="chrome", headless=True)
    page = browser.new_page(viewport={"width": 1500, "height": 990})
    errors = []
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.goto("http://127.0.0.1:3000/")

    def click(name):
        page.get_by_role("button", name=name, exact=True).first.click()

    for role in ["ADMIN", "VIEWER"]:
        page.get_by_label("Access token").fill(env["EDGEVAULT_" + role + "_TOKEN"])
        click("Sign in")
        expect(page.locator("tbody").first.locator("tr")).to_have_count(3)
        expect(page.locator("article svg")).to_have_count(4)
        if role == "VIEWER":
            expect(page.get_by_text("Drain", exact=True)).to_have_count(0)
            expect(page.locator("nav button")).to_have_count(10)
            click("Files")
            expect(page.locator(".muted")).to_contain_text("Checked")
            expect(page.get_by_text("Download", exact=True)).to_have_count(0)
            click("Sign out")
            break
        titles = page.locator("nav button").all_text_contents()
        assert len(titles) == 12
        for title in titles:
            click(title)
            expect(page.locator("h1")).to_have_text(title)
            expect(page.locator(".muted")).to_contain_text("Checked")
            assert not page.locator("p[role=alert]").count(), (title, page.locator("p[role=alert]").all_text_contents())
            if title == "Performance":
                expect(page.locator("article svg")).to_have_count(8)
            else:
                expect(page.locator("table").first).to_be_visible()
            if "capture" in sys.argv and title in ("Fleet overview", "Rotation history", "Deployments", "Performance"):
                page.screenshot(path="docs/screenshots/" + title.lower().replace(" ", "-") + ".png")
            if title == "Files":
                page.on("dialog", lambda dialog: dialog.accept())
                data = b"EdgeVault console test"
                page.locator("input[type=file]").set_input_files(
                    {"name": "console-test.bin", "mimeType": "application/octet-stream", "buffer": data}
                )
                click("Upload")
                expect(page.get_by_role("status")).to_contain_text("completed")
                page.get_by_label("Filter records").fill("console-test.bin")
                expect(page.locator("tbody tr").first).to_be_visible()
                with page.expect_download() as result:
                    click("Download")
                assert result.value.path().read_bytes() == data
        click("Sign out")
    assert not errors, errors
    browser.close()
    print("Passed admin navigation, upload and verified download, viewer permissions and sign-out")
