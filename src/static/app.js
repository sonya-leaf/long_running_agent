"use strict";

const $ = id => document.getElementById(id);
const stateLabels = {
  QUEUED: "Queued", RUNNING: "Running", WAITING_EVENT: "Awaiting approval",
  FAILED: "Failed", TIMED_OUT: "Timed out", CANCELLED: "Cancelled",
  REJECTED: "Over capacity", SUCCEEDED: "Published",
};
const phases = {
  plan_search: [0, "Planning search queries"],
  search: [1, "Retrieving papers"],
  review_papers: [2, "Checking the evidence"],
  outline_summary: [3, "Outlining the review"],
  summarize_papers: [3, "Writing the draft"],
  approval: [4, "Checking the approval decision"],
  save_report: [5, "Saving the report"],
  publish: [5, "Publishing the report"],
};
const active = s => ["QUEUED", "RUNNING", "WAITING_EVENT"].includes(s);
const time = iso => new Date(iso).toLocaleString("en-GB", {
  day: "numeric", month: "short", hour: "2-digit", minute: "2-digit", second: "2-digit"
});
const title = row => row.request.trim() || "Retrieval augmented generation for question answering";
let rows = [];
let selected = location.hash.slice(1);
let displayed = null;
let listKey = "";
let revision = 0;
let retryKey = crypto.randomUUID();
const pendingEvents = new Map();
let previousJob = selected;
let busy = false;

function message(id, text = "") {
  $(id).textContent = text;
  $(id).hidden = !text;
}

async function request(path, data, plain = false) {
  const options = {signal: AbortSignal.timeout(20000)};
  if (data) Object.assign(options, {
    method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(data)
  });
  const reply = await fetch(path, options);
  if (plain && reply.ok) return reply.text();
  const body = await reply.json();
  if (!reply.ok) {
    if (reply.status === 429 && body.job_id) return body;
    const detail = Array.isArray(body.detail) ? body.detail.map(item => item.msg).join(". ") : body.detail;
    throw new Error(detail || body.outcome || reply.statusText);
  }
  return body;
}

function badge(node, state) {
  node.dataset.state = state;
  node.textContent = stateLabels[state] || state;
}

function showJobs() {
  const filter = $("filter").value;
  const visible = rows.filter(row => filter === "all" ||
    (filter === "waiting" ? row.status === "WAITING_EVENT" :
      active(row.status) === (filter === "active")));
  const key = JSON.stringify([selected, filter, visible.map(row => [row.job_id, row.status])]);
  if (key === listKey) return;
  listKey = key;
  const list = $("list");
  list.replaceChildren();
  if (!visible.length) {
    const empty = document.createElement("div");
    empty.className = "empty";
    const heading = document.createElement("strong");
    heading.textContent = rows.length ? "No matching jobs" : "No jobs yet";
    empty.append(heading, rows.length ? "Choose another filter." :
      "Start a review to follow its progress and approve the draft here.");
    list.append(empty);
  }
  for (const row of visible) {
    const item = document.createElement("button");
    item.className = "job";
    item.setAttribute("aria-current", row.job_id === selected);
    const status = document.createElement("span");
    status.className = "badge";
    badge(status, row.status);
    const subject = document.createElement("b");
    subject.textContent = title(row);
    const meta = document.createElement("small");
    meta.textContent = [row.tenant_id, row.job_class, time(row.created_iso)].join(" · ");
    item.append(status, subject, meta);
    item.onclick = () => select(row.job_id);
    list.append(item);
  }
}

function select(id) {
  if (busy) return;
  if (selected) previousJob = selected;
  selected = id;
  revision++;
  displayed = null;
  history.replaceState(null, "", id ? "#" + id : "/");
  $("new").hidden = !id;
  $("create").hidden = Boolean(id);
  $("detail").hidden = true;
  $("summary").textContent = "";
  $("back").hidden = !rows.length;
  message("error");
  showJobs();
  refresh();
  if (!id) { retryKey = crypto.randomUUID(); $("topic").focus(); }
  if (matchMedia("(max-width:740px)").matches) document.querySelector(".sheet").scrollIntoView();
}

function showStatus(job, row, report) {
  displayed = job;
  $("detail").hidden = false;
  $("create").hidden = true;
  $("new").hidden = false;
  $("title").textContent = title(row);
  $("json").href = "/jobs/" + job.job_id;
  badge($("state"), job.state);
  $("metadata").textContent = [
    job.tenant_id, job.job_class, "Deadline " + time(job.deadline_iso),
    (job.papers_reviewed || 0) + " papers", (job.steps_executed || 0) + " steps"
  ].join(" · ");
  const [index, label] = phases[job.phase] || [-1, "Waiting for a worker"];
  [...$("progress").children].forEach((el, i) => {
    el.className = job.state === "SUCCEEDED" || i < index ? "done" : i === index ? "current" : "";
  });
  const published = job.state === "SUCCEEDED";
  $("summary").textContent = job.error || (published ? "Saved and registered in the local publication service." :
    job.cancel_requested ? "Cancellation requested. Waiting for the current step." :
    job.awaiting_approval ? "Check the draft and references before publishing." :
    job.state === "QUEUED" ? "Waiting for an execution slot." : label + "…");
  $("document").hidden = !report;
  $("caption").textContent = published ? "Published report" : "Draft for approval";
  if ($("report").textContent !== report) $("report").textContent = report;
  $("download").href = "/jobs/" + job.job_id + "/report";
  $("download").download = job.job_id + ".md";
  for (const el of document.querySelectorAll("[data-action]")) {
    el.hidden = el.dataset.action === "cancel"
      ? !active(job.state) || job.cancel_requested || job.phase === "publish"
      : !job.awaiting_approval || !report || job.cancel_requested;
    if (!active(job.state)) pendingEvents.delete(job.job_id + ":" + el.dataset.action);
  }
}

function showLoad(load) {
  const mock = load.llm_provider === "mock" && load.search_provider === "mock";
  $("mode").classList.remove("off");
  $("mode").textContent = mock ? "Simulator" : load.llm_provider + " · " + load.search_provider;
  $("note").textContent = mock
    ? "This run uses simulated papers and model responses. No API key is needed."
    : "This run uses " + load.llm_provider + " for writing and " + load.search_provider + " for search.";
  $("running").textContent = load.running_total + " / " + load.max_concurrency;
  $("queued").textContent = load.queued_total;
  $("waiting").textContent = load.waiting_total;
  $("active").textContent = load.active_total + " / " + load.queue_limit;
  $("policy").textContent = load.policy === "fair" ? "Round robin" : "FIFO";
}

let timer;
async function refresh() {
  clearTimeout(timer);
  if (busy) return;
  const version = ++revision;
  try {
    const [load, jobs] = await Promise.all([request("/load"), request("/jobs")]);
    if (version !== revision) return;
    showLoad(load);
    rows = jobs.reverse();
    $("back").hidden = !rows.length;
    showJobs();
    message("offline");
    if (selected) {
      const row = rows.find(row => row.job_id === selected);
      if (!row) return select("");
      const job = await request("/jobs/" + row.job_id);
      let report = "";
      if (job.awaiting_approval || job.state === "SUCCEEDED") {
        report = await request("/jobs/" + row.job_id + "/report", null, true);
      }
      if (version === revision) showStatus(job, row, report);
    }
  } catch (error) {
    if (version !== revision) return;
    $("mode").classList.add("off");
    $("mode").textContent = "Reconnecting";
    message("offline", "Could not refresh the workspace. Retrying automatically. " + error.message);
  } finally {
    if (version === revision) timer = setTimeout(refresh, document.hidden ? 5000 : 1500);
  }
}

async function perform(fn) {
  if (busy) return;
  busy = true;
  revision++;
  message("error");
  document.querySelectorAll("button").forEach(button => button.disabled = true);
  let next = selected;
  try {
    next = await fn() || selected;
  } catch (error) {
    message("error", error.message);
  } finally {
    busy = false;
    document.querySelectorAll("button").forEach(button => button.disabled = false);
    if (next !== selected) select(next);
    else refresh();
  }
}

$("create").oninput = () => { retryKey = crypto.randomUUID(); };
$("create").onsubmit = event => {
  event.preventDefault();
  perform(async () => {
    const data = Object.fromEntries(new FormData($("create")));
    data.deadline_seconds = Number(data.deadline_seconds);
    data.idempotency_key = retryKey;
    if (!data.request.trim()) throw new Error("Enter a research question.");
    const job = await request("/jobs", data);
    retryKey = crypto.randomUUID();
    $("filter").value = "all";
    return job.job_id;
  });
};
document.querySelectorAll("[data-action]").forEach(el => {
  el.onclick = () => perform(async () => {
    const action = el.dataset.action;
    // Keep the original ID if the response is lost after the API accepted it.
    const key = displayed.job_id + ":" + action;
    const event = {event_id: pendingEvents.get(key) || crypto.randomUUID(), event_type: "cancel", payload: {}};
    pendingEvents.set(key, event.event_id);
    if (action !== "cancel") {
      event.event_type = "approval";
      event.payload = {approval_id: displayed.pending_approval_id, decision: action};
    }
    const result = await request("/jobs/" + displayed.job_id + "/events", event);
    pendingEvents.delete(key);
    if (result.outcome.startsWith("ignored") || result.outcome === "late_approval") {
      throw new Error("The job changed before this decision arrived. Check its current status.");
    }
  });
});
$("new").onclick = () => { $("create").reset(); select(""); };
$("back").onclick = () => select(rows.find(row => row.job_id === previousJob)?.job_id || rows[0].job_id);
$("filter").onchange = showJobs;
$("example").onclick = () => {
  $("topic").value = $("topic").placeholder;
  $("topic").dispatchEvent(new Event("input", {bubbles: true}));
  $("topic").focus();
};
refresh();
