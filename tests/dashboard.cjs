// Optional DOM integration test. Only run against a local simulated stack.
const { JSDOM } = require("jsdom");
const assert = require("node:assert/strict");
const { setTimeout: sleep } = require("node:timers/promises");

const url = "http://127.0.0.1:" + (process.env.HARNESS_API_PORT || 8000);
async function run() {
  const load = await (await fetch(url + "/load")).json();
  assert.equal(load.llm_provider, "mock");
  assert.equal(load.search_provider, "mock");
  const dom = new JSDOM(await (await fetch(url)).text(), {
    url, runScripts: "outside-only", pretendToBeVisual: true
  });
  const w = dom.window;
  const get = id => w.document.getElementById(id);
  const wait = async (test, label) => {
    for (let i = 0; i < 200; i++) {
      if (test()) return;
      if (!get("error").hidden) throw Error(get("error").textContent);
      await sleep(100);
    }
    throw Error(label + ": " + get("offline").textContent + " " + get("summary").textContent);
  };
  w.AbortSignal = AbortSignal;
  w.matchMedia = () => ({ matches: false });
  const creationKeys = [];
  let outage = false;
  w.fetch = async (path, opts) => {
    if (outage && path === "/load") throw Error("Simulated outage");
    const response = await fetch(new URL(path, url), opts);
    if (path === "/jobs" && opts.method === "POST") {
      creationKeys.push(JSON.parse(opts.body).idempotency_key);
      if (creationKeys.length === 1) {
        assert.equal(response.status, 202);
        await response.text();
        throw Error("Simulated lost response");
      }
      if (creationKeys.length === 2) assert.equal(response.status, 200);
    }
    return response;
  };
  try {
    w.eval(await (await fetch(url + "/static/review.js")).text());
    w.eval(await (await fetch(url + "/static/compose.js")).text());
    w.eval(await (await fetch(url + "/static/app.js")).text());
    await wait(() => get("mode").textContent === "Simulator", "connected");
    for (const [action, expected] of [["approve", "Published"], ["reject", "Draft rejected"], ["cancel", "Cancelled"]]) {
      if (!get("new").hidden) get("new").click();
      get("example").click();
      assert.ok(get("topic").value);
      assert.match(get("count").textContent, /^[1-9]/);
      get("topic").value += " <b>example</b>";
      get("create").requestSubmit();
      if (action === "approve") {
        await wait(() => !get("error").hidden, "lost response");
        assert.match(get("error").textContent, /Simulated lost response/);
        get("create").requestSubmit();
      }
      const button = w.document.querySelector('[data-action="' + action + '"]');
      await wait(() => !get("detail").hidden && !button.hidden && !button.disabled, "action available");
      assert.equal(get("title").querySelector("b"), null);
      const draft = get("report").textContent;
      if (action !== "cancel") {
        assert.match(draft, /Related work/);
        assert.equal(get("preview").querySelector("b"), null);
        assert.ok(get("preview").querySelector("h3, h4"));
        assert.ok(get("papers").childElementCount > 0);
        get("source").click();
        assert.ok(get("preview").hidden && !get("report").hidden);
        get("source").click();
        assert.ok(!get("preview").hidden && get("report").hidden);
      }
      button.click();
      await wait(() => get("state").textContent === expected && button.hidden, expected);
      if (action === "approve") {
        assert.equal(await (await fetch(get("download").href)).text(), draft);
        assert.equal(get("caption").textContent, "Published report");
        get("activity").open = true;
        await wait(() => get("history").textContent.includes("approval"), "activity");
        assert.ok(get("history").querySelectorAll(".attempts li").length >= 7);
        outage = true;
        await wait(() => !get("offline").hidden, "scheduler outage");
        assert.equal(get("report").textContent, draft);
        outage = false;
        const title = get("title").textContent;
        get("reuse").click();
        assert.equal(get("topic").value, title);
        assert.ok(!get("create").hidden);
        get("back").click();
        await wait(() => !get("detail").hidden, "return to job");
      }
      console.log(action, expected);
    }
    assert.equal(creationKeys.length, 4);
    assert.equal(creationKeys[0], creationKeys[1]);
    assert.equal(new Set(creationKeys).size, 3);
    get("filter").value = "closed";
    get("filter").dispatchEvent(new w.Event("change"));
    assert.ok(get("list").querySelectorAll(".job").length >= 3);
    for (const [value, count] of [["no-such-id", 0], [w.location.hash.slice(1), 1]]) {
      get("search").value = value;
      get("search").dispatchEvent(new w.Event("input"));
      assert.equal(get("list").querySelectorAll(".job").length, count);
    }
    w.review.render("## <img onerror=alert()>\n- [unsafe] [safe]", [
      { id: "unsafe", source_url: "javascript:alert()" },
      { id: "safe", source_url: "https://arxiv.org/abs/2502.01234" },
    ]);
    assert.equal(get("preview").querySelector("img"), null);
    assert.equal(get("preview").querySelectorAll("a").length, 1);
    assert.equal(get("preview").querySelector("a").textContent, "[safe]");
    assert.ok(get("offline").hidden);
  } finally {
    w.close();
  }
}
run().catch(error => { console.error(error); process.exitCode = 1; });
