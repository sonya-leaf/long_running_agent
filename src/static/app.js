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

function badge(node, state, error) {
  node.dataset.state = state;
  node.textContent = state === "FAILED" && error === "draft rejected by approver"
    ? "Draft rejected" : stateLabels[state] || state;
}

function pendingReview() {
  const waiting = rows.filter(row => row.status === "WAITING_EVENT" && row.job_id !== selected);

  return waiting.sort((a, b) => Date.parse(a.deadline_iso) - Date.parse(b.deadline_iso))[0];
}

function showRemaining(job) {
  const node = $("remaining");
  const seconds = Math.ceil((Date.parse(job?.deadline_iso) - Date.now()) / 1000);

  node.hidden = !job || !active(job.state) || !Number.isFinite(seconds);

  if (node.hidden) return;

  const minutes = Math.floor(seconds / 60);
  const duration = minutes >= 60
    ? Math.floor(minutes / 60) + "h " + minutes % 60 + "m"
    : minutes + ":" + String(seconds % 60).padStart(2, "0");

  node.textContent = seconds > 0 ? duration + " left" : "Deadline reached";
  node.classList.toggle("urgent", seconds < 60);
}

function showJobs() {
  $("next").hidden = !pendingReview();

  const filter = $("filter").value;
  const query = $("search").value.trim().toLowerCase();
  const visible = rows.filter(row => {
    if (query && ![row.tenant_id, row.job_id, title(row)].some(value =>
      value.toLowerCase().includes(query))) return false;

    if (filter === "waiting") return row.status === "WAITING_EVENT";

    return filter === "all" || active(row.status) === (filter === "active");
  });
  $("searchBox").hidden = !rows.length;
  $("matches").textContent = rows.length ? visible.length : "";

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
    empty.append(heading, rows.length ? "Try another search or filter." :
      "Start a review to follow its progress and approve the draft here.");
    list.append(empty);
  }

  for (const row of visible) {
    const item = document.createElement("button");

    item.className = "job";
    item.setAttribute("aria-current", row.job_id === selected);

    const status = document.createElement("span");

    status.className = "badge";
    badge(status, row.status, row.error);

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
  $("activity").open = $("sources").open = false;
  $("history").textContent = "";
  review.markdown(false);
  message("copyStatus");
  history.replaceState(null, "", id ? "#" + id : "/");
  $("new").hidden = !id;
  $("create").hidden = Boolean(id);
  $("detail").hidden = true;
  $("summary").textContent = "";
  $("back").hidden = !rows.length;
  message("error");
  showJobs();
  refresh();

  if (!id) $("topic").focus();

  if (id && matchMedia("(max-width:740px)").matches) document.querySelector(".sheet").scrollIntoView();
}

function showStatus(job, row, report) {
  const previous = displayed;

  displayed = job;
  showRemaining(job);

  const snapshot = job.status_source === "snapshot" && active(job.state);

  $("snapshot").hidden = !snapshot;
  $("detail").hidden = false;
  $("create").hidden = true;
  $("new").hidden = false;
  $("title").textContent = title(row);
  $("json").href = "/jobs/" + job.job_id;
  badge($("state"), job.state, job.error);
  $("metadata").textContent = [
    job.tenant_id, job.job_class, "Deadline " + time(job.deadline_iso),
    (job.papers_reviewed || 0) + " papers", (job.steps_executed || 0) + " steps"
  ].join(" · ");

  const [index, label] = phases[job.phase] || [-1, "Waiting for a worker"];

  [...$("progress").children].forEach((el, i) => {
    el.className = job.state === "SUCCEEDED" || i < index ? "done" : i === index ? "current" : "";
  });

  const published = job.state === "SUCCEEDED";
  const outcomes = {
    CANCELLED: "This job was cancelled. No report was published.",
    REJECTED: "The queue is full. Reuse this question when a slot becomes available.",
    TIMED_OUT: "The deadline passed. Try again with a longer deadline.",
  };

  const error = job.error === "draft rejected by approver"
    ? "The reviewer declined this draft. No report was published." : job.error;
  $("summary").textContent = outcomes[job.state] || error || (published ? "Saved and registered in the local publication service." :
    job.cancel_requested ? "Cancellation requested. Waiting for the current step." :
    job.awaiting_approval ? "Check the draft and references before publishing." :
    job.state === "QUEUED" ? "Waiting for an execution slot." : label + "…");
  $("document").hidden = !report;
  $("caption").textContent = published ? "Published report" : "Draft for approval";
  $("reuse").hidden = active(job.state);

  if (!previous || $("report").textContent !== report) {
    review.render(report, job.related_work_papers || []);
  }

  if (!previous || job.state !== previous.state || job.steps_executed !== previous.steps_executed ||
      job.papers_reviewed !== previous.papers_reviewed) review.evidence(job);
  $("download").href = "/jobs/" + job.job_id + "/report";
  $("download").download = job.job_id + ".md";

  for (const el of document.querySelectorAll("[data-action]")) {
    el.hidden = snapshot || (el.dataset.action === "cancel"
      ? !active(job.state) || job.cancel_requested || job.phase === "publish"
      : !job.awaiting_approval || !report || job.cancel_requested);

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

async function showHistory() {
  const job = displayed;

  if (!job || !$("activity").open) return;

  if (!$("history").textContent) $("history").textContent = "Loading activity…";

  try {
    const activity = await request("/jobs/" + job.job_id + "/activity");

    if (displayed === job) review.history(job, activity, time);
  } catch (error) {
    if (displayed === job) $("history").textContent = error.message;
  }
}

function disconnected(text) {
  $("mode").classList.add("off");
  $("mode").textContent = "Reconnecting";

  for (const id of ["running", "queued", "waiting", "active", "policy"]) $(id).textContent = "—";

  message("offline", text + " Retrying automatically.");
}

let timer;

async function refresh() {
  clearTimeout(timer);

  if (busy) return;

  const version = ++revision;

  try {
    const [load, jobs] = await Promise.allSettled([request("/load"), request("/jobs")]);

    if (version !== revision) return;

    if (jobs.status === "rejected") throw jobs.reason;

    if (load.status === "fulfilled") {
      showLoad(load.value);
      message("offline");
    } else {
      disconnected("Scheduler unavailable. Saved jobs remain accessible.");
    }

    rows = jobs.value.reverse();
    $("back").hidden = !rows.length;
    showJobs();

    if (selected) {
      const row = rows.find(row => row.job_id === selected);

      if (!row) return select("");

      const job = await request("/jobs/" + row.job_id);

      if (version !== revision) return;

      let report = "";

      if (job.awaiting_approval || job.state === "SUCCEEDED") {
        const cached = displayed?.state === job.state && $("report").textContent;

        try {
          report = cached || await request("/jobs/" + row.job_id + "/report", null, true);
        } catch (error) {
          if (version === revision) message("offline", "Document unavailable. Retrying automatically.");
        }
      }

      if (version === revision) {
        showStatus(job, row, report);
        await showHistory();
      }
    }
  } catch (error) {
    if (version !== revision) return;

    disconnected("Could not refresh the workspace. " + error.message);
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

$("create").onsubmit = event => {
  event.preventDefault();
  perform(async () => {
    const data = compose.data();

    if (!data.request.trim()) throw new Error("Enter a research question.");

    const job = await request("/jobs", data);

    if (compose.data().idempotency_key === data.idempotency_key) compose.reset();

    $("filter").value = "all";
    $("search").value = "";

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

$("new").onclick = () => select("");
$("next").onclick = () => {
  const next = pendingReview();

  if (!next) return;

  $("filter").value = "waiting";
  $("search").value = "";
  select(next.job_id);
};

$("back").onclick = () => select(rows.find(row => row.job_id === previousJob)?.job_id || rows[0].job_id);
$("filter").onchange = showJobs;
$("search").oninput = showJobs;
$("activity").ontoggle = showHistory;
$("reuse").onclick = () => {
  const row = rows.find(row => row.job_id === selected);

  if (compose.reuse({request: title(row), tenant_id: row.tenant_id, job_class: row.job_class})) {
    select("");
  }
};

$("copy").onclick = async () => {
  const id = selected;

  try {
    await navigator.clipboard.writeText($("report").textContent);

    if (id === selected) message("copyStatus", "Markdown copied.");
  } catch {
    if (id !== selected) return;

    review.markdown(true);
    window.getSelection().selectAllChildren($("report"));
    message("copyStatus", "Text selected. Press Ctrl+C or ⌘+C to copy.");
  }
};

document.addEventListener("keydown", event => {
  if (event.key !== "/" || event.metaKey || event.ctrlKey || event.altKey || !rows.length) return;

  if (event.target.matches("input, textarea, select")) return;

  event.preventDefault();
  $("search").focus();
});

setInterval(() => showRemaining(displayed), 1000);
refresh();
