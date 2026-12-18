"use strict";

// Keep the form and its request identity together. A lost POST response
// should be retried under the same key, even after reloading the tab.
window.compose = (() => {
  const byId = id => document.getElementById(id);
  const form = byId("create");
  const topic = byId("topic");
  const key = "fieldnotes.composer.v1";
  let identity = crypto.randomUUID();
  let modified = false;

  function data() {
    const payload = Object.fromEntries(new FormData(form));
    payload.deadline_seconds = Number(payload.deadline_seconds);
    return {...payload, idempotency_key: identity};
  }

  function render(stored) {
    byId("count").textContent = topic.value.length.toLocaleString("en-US") + " / 4,000";
    byId("saved").hidden = !modified;
    byId("new").textContent = modified ? "Resume question" : "＋ New review";
    byId("savedLabel").textContent = stored ? "Saved in this tab" : "Unsaved question";
  }

  function persist() {
    try {
      if (modified) sessionStorage.setItem(key, JSON.stringify(data()));
      else sessionStorage.removeItem(key);
      render(true);
    } catch {
      // Storage may be disabled in an embedded or private browser.
      render(false);
    }
  }

  function fill(row) {
    form.reset();
    for (const name of ["request", "tenant_id", "job_class", "deadline_seconds"]) {
      if (row[name] !== undefined) form.elements.namedItem(name).value = row[name];
    }
  }

  function restore() {
    try {
      const row = JSON.parse(sessionStorage.getItem(key));
      if (!row || typeof row.request !== "string" || !row.idempotency_key) return;
      fill(row);
      identity = row.idempotency_key;
      modified = true;
      render(true);
    } catch {
      render(false);
    }
  }

  function reset() {
    form.reset();
    modified = false;
    identity = crypto.randomUUID();
    persist();
  }

  function change() {
    modified = true;
    identity = crypto.randomUUID();
    persist();
  }

  function reuse(row) {
    if (modified && !confirm("Replace the question saved in this tab?")) return false;
    fill(row);
    change();
    return true;
  }

  form.oninput = change;
  topic.onkeydown = event => {
    if ((event.ctrlKey || event.metaKey) && event.key === "Enter") {
      event.preventDefault();
      form.requestSubmit();
    }
  };
  byId("discard").onclick = () => { reset(); topic.focus(); };
  byId("example").onclick = () => {
    topic.value = topic.placeholder;
    change();
    topic.focus();
  };
  restore();
  return {data, reset, reuse};
})();
