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
    await page.press("#topic", "Control+Enter");
    await page.locator('[data-action="approve"]').waitFor();
    await page.locator("#preview").getByText(/Related work/).first().waitFor();
    await screenshot(page, "draft-" + width);
    const draft = await page.textContent("#report");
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
    await page.locator("#history li").first().waitFor();
    await screenshot(page, "activity-" + width);
    await page.fill("#search", new URL(page.url()).hash.slice(1));
    assert.equal(await page.locator(".job").count(), 1);
    await page.click("#reuse");
    assert.equal(await page.inputValue("#topic"), topic);
    assert.equal(await page.inputValue("[name=tenant_id]"), tenant);
    await page.click("#back");
    await page.locator("#detail").waitFor();
    assert.deepEqual(errors, []);
    console.log(width + " × " + height, outcome);
  } finally {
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
  } finally {
    await browser.close();
  }
}

run().catch(error => { console.error(error); process.exitCode = 1; });
