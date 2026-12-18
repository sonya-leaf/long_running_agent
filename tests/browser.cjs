// Optional end-to-end checks for the local simulator. Use a new Chromium
// profile and never attach to an existing browser or contact a model.
const { chromium } = require("playwright-core");
const assert = require("node:assert/strict");
const fs = require("node:fs/promises");
const path = require("node:path");

const port = Number(process.env.HARNESS_API_PORT || 8000);
const url = "http://127.0.0.1:" + port;
const output = path.join(__dirname, "..", "data", "screenshots");
const sizes = [[768, 1024], [390, 844], [320, 680], [1280, 900]];

async function screenshot(page, name) {
  const overflow = await page.evaluate(() => {
    const nodes = document.querySelectorAll("body, .sheet, .bar, .stats, .actions, #progress");
    return [...nodes].filter(node => node.scrollWidth > node.clientWidth + 1)
      .map(node => node.id || node.className || node.tagName);
  });
  assert.deepEqual(overflow, [], name + " overflows: " + overflow);
  await page.screenshot({path: path.join(output, name + ".png")});
}

async function check(browser, width, height) {
  const page = await browser.newPage({viewport: {width, height}});
  page.setDefaultTimeout(30000);
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  try {
    // Validate copy without touching the host clipboard.
    await page.addInitScript(() => Object.defineProperty(navigator, "clipboard", {
      value: {writeText: async text => { window.copiedText = text; }}
    }));
    await page.goto(url);
    await page.getByText("Simulator", {exact: true}).waitFor();
    await screenshot(page, "form-" + width);
    if (height >= 800) {
      const button = await page.locator("#create .primary").boundingBox();
      assert.ok(button.y + button.height <= height, "Start button below fold");
    }
    const [tenant, topic] = {
      1280: ["alice", "How do researchers evaluate retrieval-augmented generation?"],
      768: ["carol", "Can synthetic data improve search relevance?"],
      390: ["bob", "How does cold start affect music discovery?"],
      320: ["alice", "Which benchmarks measure citation accuracy?"],
    }[width];
    await page.fill("#topic", topic);
    await page.fill("[name=tenant_id]", tenant);
    await page.locator("#saved").waitFor();
    const receipts = [];
    if (width === 390) {
      await page.route("**/jobs", async route => {
        if (route.request().method() !== "POST") return route.continue();
        const reply = await route.fetch();
        const row = await reply.json();
        receipts.push([reply.status(), row.job_id]);
        if (receipts.length === 1) return route.abort();
        return route.fulfill({response: reply});
      });
      await page.press("#topic", "Control+Enter");
      await page.locator("#error").waitFor();
      await page.reload();
      await page.locator("#saved").waitFor();
      assert.equal(await page.inputValue("#topic"), topic);
      assert.equal(await page.inputValue("[name=tenant_id]"), tenant);
    }
    await page.press("#topic", "Control+Enter");
    await page.locator('[data-action="approve"]').waitFor();
    await page.locator("#preview").getByText(/Related work/).first().waitFor();
    if (width === 390) {
      assert.deepEqual(receipts.map(([code]) => code), [202, 200]);
      assert.equal(receipts[0][1], receipts[1][1]);
    }
    assert.match(await page.textContent("#remaining"), /left/);
    await screenshot(page, "draft-" + width);
    const draft = await page.textContent("#report");
    await page.click("#copy");
    await page.locator("#copyStatus").waitFor();
    assert.equal(await page.evaluate(() => window.copiedText), draft);
    await page.click("#source");
    assert.ok(await page.isVisible("#report"));
    await page.click("#source");
    await page.click("#sources summary");
    assert.ok(await page.locator("#papers section").count());
    const action = width === 768 ? "reject" : width === 320 ? "cancel" : "approve";
    const outcome = {approve: "Published", reject: "Draft rejected", cancel: "Cancelled"}[action];
    await page.click('[data-action="' + action + '"]');
    await page.locator("#state").filter({hasText: outcome}).waitFor();
    if (action === "approve") {
      const response = await page.request.get(url + await page.getAttribute("#download", "href"));
      assert.equal(await response.text(), draft);
    }
    await page.click("#activity summary");
    await page.locator("#history .deliveries li").first().waitFor();
    assert.ok(await page.locator("#history .attempts li").count() >= 5);
    await screenshot(page, "activity-" + width);
    await page.keyboard.press("/");
    assert.equal(await page.evaluate(() => document.activeElement.id), "search");
    await page.fill("#search", new URL(page.url()).hash.slice(1));
    assert.equal(await page.locator(".job").count(), 1);
    await page.click("#reuse");
    assert.equal(await page.inputValue("#topic"), topic);
    assert.equal(await page.inputValue("[name=tenant_id]"), tenant);
    await page.click("#back");
    await page.locator("#detail").waitFor();
    await page.click("#new");
    assert.equal(await page.inputValue("#topic"), topic);
    await page.click("#discard");
    assert.equal(await page.inputValue("#topic"), "");
    assert.deepEqual(errors, []);
    console.log(width + " × " + height, outcome);
  } finally {
    await page.close();
  }
}

async function checkReviewQueue(browser) {
  const page = await browser.newPage({viewport: {width: 1280, height: 900}});
  const jobs = [];
  try {
    // Keep an existing user's review queue intact. Only operate on IDs
    // created by this check on an otherwise idle simulator.
    const load = await (await page.request.get(url + "/load")).json();
    if (load.active_total) return;
    for (const [seconds, request] of [
      [240, "How do researchers measure novelty in search results?"],
      [120, "Which metrics capture diversity in recommendations?"],
    ]) {
      const reply = await page.request.post(url + "/jobs", {
        data: {request, tenant_id: "carol", deadline_seconds: seconds}
      });
      assert.equal(reply.status(), 202);
      jobs.push((await reply.json()).job_id);
    }
    await page.goto(url);
    await page.locator("#waiting").filter({hasText: /^2$/}).waitFor();
    await page.click("#next");
    await page.locator("#preview").waitFor();
    assert.equal(new URL(page.url()).hash, "#" + jobs[1]);
    await screenshot(page, "queue");
    await page.click("#next");
    await page.locator("#preview").waitFor();
    assert.equal(new URL(page.url()).hash, "#" + jobs[0]);
    console.log("Review queue ordered by deadline");
  } finally {
    for (const id of jobs) await page.request.post(url + "/jobs/" + id + "/cancel");
    await page.close();
  }
}

async function run() {
  const load = await (await fetch(url + "/load")).json();
  assert.equal(load.llm_provider, "mock");
  assert.equal(load.search_provider, "mock");
  await fs.mkdir(output, {recursive: true});
  const browser = await chromium.launch({channel: "chrome", headless: true, chromiumSandbox: true});
  try {
    for (const [width, height] of sizes) await check(browser, width, height);
    await checkReviewQueue(browser);
  } finally {
    await browser.close();
  }
}

run().catch(error => { console.error(error); process.exitCode = 1; });
