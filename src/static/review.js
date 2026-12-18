"use strict";

// Render a deliberately small Markdown subset using text nodes. The only
// external links come from the retrieval adapter's verified arXiv metadata.
window.review = (() => {
  const byId = id => document.getElementById(id);

  function element(tag, text) {
    const node = document.createElement(tag);
    if (text) node.textContent = text;
    return node;
  }

  function link(label, url) {
    if (!/^https:\/\/arxiv\.org\/(?:abs|pdf)\/[a-z0-9./-]+$/i.test(url)) {
      return document.createTextNode(label);
    }
    const a = element("a", label);
    a.href = url;
    a.target = "_blank";
    a.rel = "noopener noreferrer";
    return a;
  }

  function inline(line, citations) {
    const fragment = document.createDocumentFragment();
    for (const token of line.split(/(\*\*[^*]+\*\*|\[[^\]]+\])/g)) {
      const id = token.slice(1, -1);
      if (token.startsWith("**") && token.endsWith("**")) {
        fragment.append(element("strong", token.slice(2, -2)));
      } else if (token.startsWith("[") && citations.has(id)) {
        fragment.append(link(token, citations.get(id)));
      } else {
        fragment.append(token);
      }
    }
    return fragment;
  }

  function render(text, papers) {
    const preview = byId("preview");
    const citations = new Map(papers.map(p => [p.id, p.source_url]));
    const lines = text.split(/\r?\n/);
    const content = document.createDocumentFragment();
    let list;
    for (const line of lines) {
      if (!line.startsWith("- ")) list = null;
      if (!line.trim()) continue;
      const heading = line.match(/^(#{1,6})\s+(.+)/);
      if (heading) {
        const node = element(heading[1].length === 1 ? "h3" : "h4");
        node.append(inline(heading[2], citations));
        content.append(node);
      } else if (line.startsWith("- ")) {
        if (!list) {
          list = element("ul");
          content.append(list);
        }
        const item = element("li");
        item.append(inline(line.slice(2), citations));
        list.append(item);
      } else {
        const p = element("p");
        p.append(inline(line, citations));
        content.append(p);
      }
    }
    preview.replaceChildren(content);
    byId("report").textContent = text;
    preview.scrollTop = byId("report").scrollTop = 0;
  }

  function markdown(enabled) {
    byId("source").setAttribute("aria-pressed", String(enabled));
    byId("source").textContent = enabled ? "Preview" : "Markdown";
    byId("report").hidden = !enabled;
    byId("preview").hidden = enabled;
  }

  function evidence(job) {
    const papers = job.related_work_papers || [];
    const notes = new Map((job.literature_notes || []).map(n => [n.id, n]));
    byId("sources").hidden = !papers.length;
    byId("sourceCount").textContent = papers.length;
    const entries = papers.map(paper => {
      const section = element("section");
      const note = notes.get(paper.id);
      const source = { arxiv_pdf: "PDF excerpt", abstract_only: "Abstract only" };
      const kind = source[paper.text_source] || "Simulated";
      const label = note ? (note.relevant ? "Included" : "Excluded") : "Pending review";
      section.append(element("small", kind + " · " + label));
      const title = element("h4");
      title.append(link(paper.title, paper.source_url));
      section.append(title, element("p", note?.summary || paper.authors));
      if (paper.retrieval_warning) section.append(element("small", paper.retrieval_warning));
      return section;
    });
    byId("papers").replaceChildren(...entries);
  }

  function attempts(activity, formatTime) {
    const fragment = document.createDocumentFragment();
    const steps = activity.steps || [];
    if (!steps.length) return fragment;
    const caption = activity.has_earlier_steps ? "Latest step attempts" : "Step attempts";
    const list = element("ol");
    list.className = "attempts";
    const longest = Math.max(0.001, ...steps.map(step => step.duration_s));
    for (const step of [...steps].reverse()) {
      const item = element("li");
      item.dataset.outcome = step.outcome;
      const label = step.step.replaceAll("_", " ");
      const name = element("strong", label[0].toUpperCase() + label.slice(1));
      const seconds = step.duration_s;
      const duration = seconds >= 1 ? seconds.toFixed(2) + " s"
        : seconds < 0.001 ? "< 1 ms" : Math.round(seconds * 1000) + " ms";
      const result = step.outcome === "completed" ? "" : " · " + step.outcome;
      const meta = formatTime(step.finished_iso) + " · attempt " + step.attempt + result;
      const meter = element("span");
      meter.className = "meter";
      meter.style.width = Math.max(1, 100 * seconds / longest) + "%";
      item.append(name, element("span", duration), element("small", meta), meter);
      list.append(item);
    }
    fragment.append(element("h4", caption), list);
    return fragment;
  }

  function history(job, activity, formatTime) {
    const ledger = element("dl");
    for (const [label, value] of [
      ["Job ID", job.job_id],
      ["Created", formatTime(job.created_iso)],
      ["First start", job.started_iso && formatTime(job.started_iso)],
      ["Completed", job.completed_iso && formatTime(job.completed_iso)],
      ["Recorded work", activity.work_seconds + " s · " + activity.finished_attempts + " attempts"],
    ]) {
      if (value) ledger.append(element("dt", label), element("dd", value));
    }
    const list = element("ol");
    list.className = "deliveries";
    for (const event of activity.deliveries) {
      const item = element("li");
      item.append(
        element("strong", event.event_type + " · " + event.outcome.replaceAll("_", " ")),
        element("small", formatTime(event.received_iso) + " · attempt " + event.attempt_no),
        element("code", event.event_id)
      );
      list.append(item);
    }
    const label = activity.deliveries.length
      ? (activity.has_earlier ? "20 latest event deliveries" : "Event deliveries")
      : "No external events yet.";
    byId("history").replaceChildren(ledger, attempts(activity, formatTime), element("h4", label), list);
  }

  byId("source").onclick = () => markdown(byId("report").hidden);
  return { render, evidence, history, markdown };
})();
