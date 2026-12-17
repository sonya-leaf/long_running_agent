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
  w.fetch = (path, opts) => fetch(new URL(path, url), opts);
  try {
    w.eval(await (await fetch(url + "/static/app.js")).text());
    await wait(() => get("mode").textContent === "Simulator", "connected");
    for (const [action, expected] of [["approve", "Published"], ["reject", "Failed"], ["cancel", "Cancelled"]]) {
      if (!get("new").hidden) get("new").click();
      get("example").click();
      assert.ok(get("topic").value);
      get("topic").value += " <b>example</b>";
      get("create").requestSubmit();
      const button = w.document.querySelector('[data-action="' + action + '"]');
      await wait(() => !get("detail").hidden && !button.hidden && !button.disabled, "action available");
      assert.equal(get("title").querySelector("b"), null);
      const draft = get("report").textContent;
      if (action !== "cancel") assert.match(draft, /Related work/);
      button.click();
      await wait(() => get("state").textContent === expected && button.hidden, expected);
      if (action === "approve") {
        assert.equal(await (await fetch(get("download").href)).text(), draft);
        assert.equal(get("caption").textContent, "Published report");
      }
      console.log(action, expected);
    }
    get("filter").value = "closed";
    get("filter").dispatchEvent(new w.Event("change"));
    assert.ok(get("list").querySelectorAll(".job").length >= 3);
    assert.ok(get("offline").hidden);
  } finally {
    w.close();
  }
}
run().catch(error => { console.error(error); process.exitCode = 1; });
