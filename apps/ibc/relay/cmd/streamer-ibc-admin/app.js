"use strict";
const $ = (id) => document.getElementById(id),
  esc = (s) =>
    String(s ?? "").replace(/[&<>"']/g, (c) => "&#" + c.charCodeAt(0) + ";"),
  fmt = (n) => (n == null ? "—" : n.toLocaleString("en-US")),
  ms = (n) => (n == null ? "—" : (n / 1000).toFixed(2) + " s"),
  clock = (t) => new Date(t).toLocaleTimeString();
let disconnected = false;
let f,
  tab = 0,
  scope = "All networks",
  search = "",
  busy = false,
  packets = [],
  nodes = [],
  links = [];
const titles = [
  "Interchain watch",
  "Streamers",
  "Channels",
  "Packet recovery",
  "Requests",
];
const name = (id) => esc(f.Nodes.find((n) => n.ID === id)?.Name || id),
  number = (id) => f.Nodes.findIndex((n) => n.ID === id);
const colors = [
  "#f6bc5b",
  "#bc96ff",
  "#45c6ff",
  "#aebccb",
  "#66e0b2",
  "#889efe",
  "#dd99ee",
];
const color = (i) => colors[i % colors.length],
  badge = (s, c = "") =>
    `<span class="badge ${c}"><i class="dot"></i>${esc(s)}</span>`;
const act = (a, t, c = "bare") =>
  `<button class="${c}" data-act="${esc(a)}">${t}</button>`;
const icon = (i) =>
  `<svg class="avatar" viewBox="0 0 32 32"><circle cx="16" cy="16" r="15" fill="${color(i)}" fill-opacity=".16"/><text x="16" y="21" fill="${color(i)}" font-size="14" font-weight="700" text-anchor="middle">${esc(f.Nodes[i]?.Name[0])}</text></svg>`;
const pair = (a, b) => name(a) + '<span class="sep">⇄</span>' + name(b);
const row = (a, b) =>
  `<div class="row"><span>${a}</span><span>${b}</span></div>`;
const card = (title, body, right = "") =>
  `<article class="card"><div class="top"><h2>${title}</h2>${right}</div>${body}</article>`;
const empty = (t) => `<div class="empty">${esc(t)}</div>`;
const table = (h, rows) =>
  rows.length
    ? `<div class="scroll"><table><thead><tr>${h.map((s) => "<th>" + s + "</th>").join("")}</tr></thead><tbody>${rows.join("")}</tbody></table></div>`
    : empty("No entries in this view");
const tr = (a, values) =>
  `<tr data-act="${esc(a)}" tabindex="0">${values.map((v) => "<td>" + v + "</td>").join("")}</tr>`;
const test = (id) => f.Nodes.find((n) => n.ID === id)?.Testnet,
  matches = (id) =>
    scope === "All networks" || test(id) === (scope === "Testnets");
const issues = (l) =>
  !l.Open
    ? "Unverified"
    : l.Ends.find((e) => e.Status !== "Active")?.Status ||
      (l.Issues?.length ? "Partial scan" : "Active");
const health = (l) =>
  badge(
    issues(l),
    issues(l) === "Active" ? "" : issues(l) === "Expired" ? "red" : "warn",
  );
const healthy = (n) =>
  n.Problem ? badge("Check feed", "warn") : badge("Online");
const ago = (t) => {
  const delta = (Date.now() - Date.parse(t)) / 1000;
  if (!Number.isFinite(delta) || delta > 31536000) return "Unknown";
  if (delta < 0) return "Just now";
  return delta < 60
    ? Math.floor(delta) + "s ago"
    : delta < 3600
      ? Math.floor(delta / 60) + "m ago"
      : Math.floor(delta / 3600) + "h ago";
};
const dateTime = (t) =>
  Date.parse(t) > 0
    ? new Date(t).toLocaleString("en-US", {
        month: "short",
        day: "numeric",
        hour: "numeric",
        minute: "2-digit",
      })
    : "Unconfirmed";
const worker = (e) => f.Maintenance?.Paths?.[e.Chain + "/" + e.Channel];
function workerState(e) {
  const w = worker(e);
  if (!test(e.Chain)) return "Monitor only";
  if (
    disconnected ||
    f.Nodes[number(e.Chain)]?.Problem ||
    f.Nodes[number(w?.Peer)]?.Problem
  )
    return "Reader offline";
  if (
    !w ||
    w.Client !== e.Client ||
    w.Peer !==
      f.Links.find((l) => l.Ends.includes(e))?.Ends.find((x) => x !== e)?.Chain
  )
    return "No telemetry";
  if (!Date.parse(w.Checked) || Date.now() - Date.parse(w.Checked) > 135000)
    return "Stale";
  if (!f.Maintenance.Live) return "Observe only";
  if (w.Error)
    return w.Error.includes("AccountInfo")
      ? "Check fees"
      : w.Error.includes("waiting for verified")
        ? "Waiting"
        : "Deferred";
  if (!w.LastTx) return "Confirming";
  if (!Date.parse(w.Expires) || !Date.parse(w.Refresh)) return "Unconfirmed";
  if (Date.parse(w.Expires) < Date.now()) return "Expired";
  if (Date.parse(w.Refresh) < Date.now() - 120000) return "Refresh overdue";
  return "Running";
}
const okRoute = (l) =>
  issues(l) === "Active" &&
  !l.Ends.some((e) => f.Nodes[number(e.Chain)]?.Problem) &&
  freshScan();
const freshScan = () =>
  Date.now() - Date.parse(f.Scanned) < 120000 && !disconnected;
function routeState(l) {
  if (!freshScan()) return "Scan stale";
  if (issues(l) !== "Active") return issues(l);
  if (!okRoute(l)) return "Reader offline";
  if (test(l.Ends[0].Chain)) {
    const states = l.Ends.map(workerState);
    return states.find((v) => v !== "Running") || "Running";
  }
  return "Active";
}
const good = (s) => ["Active", "Running"].includes(s);
function report() {
  const bad = links.filter((l) => !good(routeState(l)));
  const offline = nodes.filter((n) => n.Problem);
  const visibleTest = nodes.some((n) => n.Testnet);
  const total = links.length;
  const unknown =
    !freshScan() || !total || links.some((l) => !l.Open || l.Issues?.length);
  const metric = (label, value, desc) =>
    `<div class="metric"><span class="k">${label}</span><strong>${value}</strong><p>${desc}</p></div>`;
  const count = (n, t) => `${n}<small> / ${t}</small>`;
  const up = nodes.length - offline.length;
  const active = links.filter((l) => issues(l) === "Active").length;
  const watched = links.flatMap((l) => l.Ends).filter((e) => test(e.Chain));
  const running = watched.filter((e) => workerState(e) === "Running").length;
  const caption = disconnected
    ? "Console disconnected"
    : !total
      ? "Checking channel pairs"
      : !freshScan()
        ? "Channel scan is stale"
        : offline.length
          ? offline.length +
            " reader" +
            (offline.length === 1 ? "" : "s") +
            " offline"
          : bad.length
            ? bad.length +
              " route" +
              (bad.length === 1 ? " needs" : "s need") +
              " attention"
            : packets.length
              ? "Packets in transit"
              : "All routes healthy";
  const detail = offline.length
    ? offline.map((n) => esc(n.Name)).join(", ") + " · Check the reader feed"
    : bad.length
      ? [...new Set(bad.map(routeState))].map(esc).join(" · ")
      : !total
        ? "Waiting for both ends of each channel"
        : unknown
          ? "Coverage is incomplete"
          : "Channel scan " + ago(f.Scanned);
  return `<section class="brief"><div class="lead"><div class="signal ${bad.length || offline.length || unknown ? "warn" : "mint"}"><i class="dot"></i>${caption}</div><div class="sub">${detail}</div></div>
 ${metric("Readers", count(up, nodes.length), "Reporting")}
 ${metric("Channels", !freshScan() || !total ? "—" : count(active, total), "Both clients active")}
 ${visibleTest ? metric("Auto relay", watched.length && f.Maintenance ? count(running, watched.length) : "—", "Testnet directions") : ""}
 ${metric("Packets", unknown ? (packets.length ? packets.length + "+" : "—") : packets.length, unknown ? "Partial scan" : "Outstanding")}</section>`;
}
function watch() {
  const ordered = [...links].sort(
    (a, b) =>
      Number(good(routeState(a))) - Number(good(routeState(b))) ||
      Number(test(b.Ends[0].Chain)) - Number(test(a.Ends[0].Chain)),
  );
  const rows = ordered
    .map((l) => {
      const [a, b] = l.Ends;
      const state = routeState(l),
        fresh = good(state),
        known = freshScan() && l.Open && !l.Issues?.length;
      const lane = (e) =>
        `<span class="terminal"><b>${name(e.Chain)}</b><small>${esc(e.Channel)}</small></span>`;
      return act(
        "link:" + f.Links.indexOf(l),
        `<span class="runline">${lane(a)}<svg viewBox="0 0 120 26" aria-hidden="true" class="${fresh ? "ok" : "fault"}"><path d="M4 9H116l-5-4M116 17H4l5 4"/><circle cx="4" cy="9" r="2.5"/><circle cx="116" cy="17" r="2.5"/></svg>${lane(b)}</span><span class="env">${test(a.Chain) ? "Testnet" : "Mainnet"}</span><span class="state ${fresh ? "mint" : "warn"}"><i class="dot"></i>${esc(state)}</span><span class="num">${known ? fmt(l.Pending?.length || 0) : "—"}</span><span class="chev">›</span>`,
        "lane",
      );
    })
    .join("");
  const readerList = nodes
    .map((n) =>
      act(
        "node:" + number(n.ID),
        `<span class="station"><i class="dot ${n.Problem ? "red" : "mint"}"></i>${esc(n.Name)}</span><span class="height ${n.Problem ? "red" : ""}">${n.Problem ? "Offline" : n.Height ? fmt(n.Height) : "Waiting"}</span>`,
        "reader",
      ),
    )
    .join("");
  const deadlines = links
    .flatMap((l) => l.Ends)
    .filter((e) => test(e.Chain))
    .map((e) => [e, worker(e)])
    .filter(([, w]) => Date.parse(w?.Expires) > 0)
    .sort((a, b) => Date.parse(a[1].Expires) - Date.parse(b[1].Expires));
  const due = deadlines[0];
  const clients = due
    ? `<section class="deadline"><span class="k">Earliest client expiry</span><h3>${dateTime(due[1].Expires)}</h3>${act("link:" + f.Links.findIndex((l) => l.Ends.includes(due[0])), name(due[0].Chain) + " · " + esc(due[0].Client) + " ↗")}<p>${workerState(due[0]) === "Running" ? "Refresh due " + dateTime(due[1].Refresh) : "Refresh unconfirmed"}</p></section>`
    : "";
  return (
    report() +
    `<div class="spread"><section><div class="sectionHead"><h2>Transfer routes</h2>${act("tab:2", "Channel details ↗")}</div><div class="lane key"><span>Endpoints</span><span class="env">Network</span><span>State</span><span class="num">Pending</span><span></span></div>${rows || empty("Waiting for the first channel scan")}</section>
 <aside><div class="sectionHead"><h2>Readers</h2>${act("tab:1", "Inspect ↗")}</div><div class="key reader"><span>Network</span><span>Latest block</span></div>${readerList}${clients}</aside></div>
 <div class="below">${attention()}<details><summary>Network map</summary>${topology()}</details></div>`
  );
}
function maintenance(e) {
  if (!test(e.Chain)) return "";
  const w = worker(e);
  return (
    row("Automatic relay", esc(workerState(e))) +
    (w ? row("State source", "P2P headers · RPC proofs") : "") +
    (!w
      ? ""
      : (w.Error ? `<p class="warn">${esc(w.Error)}</p>` : "") +
        row("Last check", ago(w.Checked)) +
        row("Refresh due", w.LastTx ? dateTime(w.Refresh) : "Unconfirmed") +
        row("Trust expires", dateTime(w.Expires)) +
        row("Fee wallet", esc(w.Address)) +
        row("Last client update", esc(w.LastTx) || "Unconfirmed"))
  );
}

function topology() {
  const pos = {},
    group = [nodes.filter((n) => !test(n.ID)), nodes.filter((n) => test(n.ID))],
    split = group.every((g) => g.length);
  let svg = "";
  for (const [i, g] of group.entries()) {
    if (!g.length) continue;
    const x0 = split ? (i ? 535 : 200) : 340,
      width = split ? (i ? 280 : 340) : 600;
    svg += `<text class="label" x="${x0}" y="25" text-anchor="middle">${i ? "TESTNETS" : "MAINNETS"}</text>`;
    g.forEach((n, k) => {
      let angle = (2 * Math.PI * k) / g.length - Math.PI / 2;
      let x = x0 + width * 0.39 * Math.cos(angle),
        y = 147 + 92 * Math.sin(angle);
      if (g.length === 4) {
        x = x0 + (k % 2 ? 1 : -1) * width * 0.32;
        y = k < 2 ? 79 : 224;
      }
      if (g.length === 3) {
        x = x0 + (k === 0 ? 0 : k === 1 ? -1 : 1) * width * 0.32;
        y = k === 0 ? 70 : 222;
      }
      pos[n.ID] = [x, y];
    });
  }
  if (split)
    svg += '<path stroke="#324050" stroke-dasharray="3 7" d="M377 24v274"/>';
  function line(a, b, i) {
    if (!pos[a] || !pos[b]) return;
    const [x, y] = pos[a],
      [u, v] = pos[b],
      path = `M${x} ${y}L${u} ${v}`;
    const live = i >= 0 && issues(f.Links[i]) === "Active",
      stroke = i < 0 ? "#607286" : live ? "#287769" : "#d09858";
    svg += `<g role="button" tabindex="0" data-act="${i < 0 ? "new" : "link:" + i}"><title>${name(a)} to ${name(b)}</title><path d="${path}" stroke="transparent" stroke-width="16"/><path d="${path}" stroke="${stroke}" stroke-width="1.7" ${i < 0 ? 'stroke-dasharray="5 6"' : ""}/>${live ? `<path class="flow" d="${path}" stroke="#65eed3" stroke-width="2.2"/>` : ""}</g>`;
  }
  links.forEach((l) => line(...l.Ends.map((e) => e.Chain), f.Links.indexOf(l)));
  f.Pairs.forEach((p) => line(...p, -1));
  for (const n of nodes) {
    const i = number(n.ID),
      [x, y] = pos[n.ID],
      c = color(i);
    svg += `<g role="button" aria-label="${esc(n.Name)}" tabindex="0" data-act="node:${i}" transform="translate(${x} ${y})"><circle r="28" fill="#111e29" stroke="${c}" stroke-opacity=".22"/><circle class="outline" r="21" fill="${c}" fill-opacity=".15" stroke="${c}"/><text text-anchor="middle" y="6" font-weight="700" font-size="17">${esc(n.Name[0])}</text><circle cx="16" cy="-15" r="5" fill="${n.Problem ? "#ff8390" : "#55e2c2"}" stroke="#0d1620" stroke-width="2"/><rect x="-51" y="29" width="102" height="39" rx="7" fill="#0d1620"/><text font-weight="550" text-anchor="middle" y="44">${esc(n.Name)}</text><text text-anchor="middle" y="60" class="height">${n.Height ? fmt(n.Height) : "Offline"}</text></g>`;
  }
  return card(
    "Network map",
    `<div class="map"><svg viewBox="0 0 700 310" aria-label="Monitored network topology">${svg}</svg></div>`,
    '<div class="legend"><span><i class="dot mint"></i>Active</span><span><i class="dot warn"></i>Review</span><span>┄ Proposed</span></div>',
  );
}
function attention() {
  let list = [];
  const add = (a, s, t, n, c = "warn") =>
    list.push(
      act(
        a,
        `<span class="mark ${c}">${s}</span><div><b>${t}</b><p>${n}</p></div><span class="chev">›</span>`,
        "item",
      ),
    );
  nodes
    .filter((n) => n.Problem)
    .forEach((n) =>
      add("node:" + number(n.ID), "!", esc(n.Name), esc(n.Problem), "red"),
    );
  for (const l of links.filter((l) => issues(l) !== "Active")) {
    let a = l.Ends.find((e) => e.Status !== "Active") || l.Ends[0];
    add(
      "link:" + f.Links.indexOf(l),
      "!",
      pair(...l.Ends.map((e) => e.Chain)) + " · " + esc(issues(l)),
      esc(a.Problem || l.Issues?.[0] || a.Client + " · " + a.Channel),
      issues(l) === "Expired" ? "red" : "warn",
    );
  }
  for (const l of links.filter(
    (l) =>
      test(l.Ends[0].Chain) && issues(l) === "Active" && !good(routeState(l)),
  ))
    add(
      "link:" + f.Links.indexOf(l),
      "!",
      pair(...l.Ends.map((e) => e.Chain)),
      esc(routeState(l)),
    );
  const count = packets.filter(
    (p) =>
      p.State === "Relay acknowledgement" || p.State === "Receive or timeout",
  ).length;
  if (count)
    add(
      "tab:3",
      "↗",
      count + " recovery candidate" + (count === 1 ? "" : "s"),
      "Review delivery and timeout proofs before signing.",
      "mint",
    );
  if (packets.length - count)
    add(
      "tab:3",
      "?",
      packets.length - count + " need investigation",
      "Receipt or acknowledgement evidence is incomplete.",
    );
  if (f.Pairs.length && scope !== "Mainnets")
    add(
      "new",
      "＋",
      "Testnet connections",
      "Review eligible pairs and signer budgets.",
      "mint",
    );
  return card(
    "Operator queue",
    list.slice(0, 4).join("") || empty("No packet or reader alerts"),
    badge(f.Enabled ? "Approval required" : "Observe only", "dim"),
  );
}
function channelList() {
  return card(
    "Transfer channels",
    table(
      [
        "Networks",
        "Channels",
        "Clients",
        "Sends",
        "Receive p95 ⇄",
        "Timeouts",
        "Outstanding",
      ],
      links.map((l) => {
        let [a, b] = l.Ends,
          d = l.Directions,
          valid = d.every((x) => x.ready);
        return tr("link:" + f.Links.indexOf(l), [
          icon(number(a.Chain)) +
            "<strong>" +
            pair(a.Chain, b.Chain) +
            "</strong>",
          `<span class="mono">${esc(a.Channel)} / ${esc(b.Channel)}</span>`,
          health(l),
          valid ? d[0].sent + d[1].sent : "—",
          d.map((x) => (x.ready ? ms(x.p95_ms) : "—")).join(" / "),
          valid ? d[0].timeouts + d[1].timeouts : "—",
          !l.Open
            ? "—"
            : (l.Pending?.length || 0) + (l.Issues?.length ? "+" : ""),
        ]);
      }),
    ),
    `<span class="small">${f.Scanned.startsWith("0001") ? "Checking both ends…" : "Chain scan · " + clock(f.Scanned)}</span>`,
  );
}
function packetList() {
  const q = search.trim().toLowerCase();
  return table(
    [
      "Source → destination",
      "Source channel",
      "Sequence",
      "Evidence",
      "Details",
    ],
    packets
      .map((p, i) => ({ p, i }))
      .filter(
        ({ p }) =>
          (!channelFilter ||
            channelFilter.some(
              (e) => e.Chain === p.From && e.Channel === p.Channel,
            )) &&
          (name(p.From) + name(p.To) + Object.values(p).join(" "))
            .toLowerCase()
            .includes(q),
      )
      .map(({ p, i }) =>
        tr("packet:" + i, [
          name(p.From) + " → " + name(p.To),
          esc(p.Channel),
          "#" + esc(p.Sequence),
          badge(
            p.State,
            p.State.startsWith("R") && !p.State.startsWith("Received")
              ? ""
              : "warn",
          ),
          "Review ›",
        ]),
      ),
  );
}
function render() {
  if (!f?.Nodes?.length) return;
  f.Pairs ??= [];
  f.Links ??= [];
  nodes = f.Nodes.filter((n) => matches(n.ID));
  links = f.Links.filter((l) => matches(l.Ends[0].Chain));
  packets = links.flatMap((l) => l.Pending || []);
  const focus = document.activeElement;
  const focusKey = focus?.dataset?.act;
  const focusId = focus?.id;
  $("open").hidden = !f.Pairs.length;
  $("access").textContent = f.Enabled ? "Operator access" : "Console read only";
  $("dateline").textContent =
    new Date(f.At).toLocaleDateString("en-US", {
      weekday: "long",
      month: "long",
      day: "numeric",
    }) + " · ICS-20";
  $("title").textContent = titles[tab];
  $("open").disabled = !f.Pairs.length;
  $("tabs").innerHTML =
    ["Overview", "Streamers", "Channels", "Packets", "Requests"]
      .map((t, i) =>
        act(
          "tab:" + i,
          t +
            (i < 1
              ? ""
              : `<span class="count">${[0, nodes.length, links.length, packets.length, f.Jobs.length][i]}</span>`),
          tab === i ? "on" : "",
        ),
      )
      .join("") + '<div class="spacer"></div>';
  $("updated").textContent = "Updated " + clock(f.At);
  let body = "";
  const filters =
    tab === 3
      ? `<input type="search" id="search" placeholder="Chain, sequence or state" aria-label="Find a packet" value="${esc(search)}">`
      : "";
  $("group").innerHTML =
    tab === 4
      ? ""
      : `<select id="scope" aria-label="Network group">${["All networks", "Mainnets", "Testnets"].map((s) => `<option ${scope === s ? "selected" : ""}>${s}</option>`).join("")}</select>`;
  if (tab === 0) body = watch();
  if (tab === 1)
    body = card(
      "Streamers",
      table(
        [
          "Network",
          "Chain ID",
          "Mode",
          "Status",
          "Height",
          "Proof height",
          "Gaps",
          "Signer",
        ],
        nodes.map((n) =>
          tr("node:" + number(n.ID), [
            icon(number(n.ID)) + esc(n.Name),
            esc(n.ID),
            esc(n.Mode),
            healthy(n),
            fmt(n.Height),
            fmt(n.Proof || null),
            n.Proof === 0 || ["ibc-only", "embedded"].includes(n.Mode) ? n.Gaps : "—",
            n.Signer ? "Configured" : "Off",
          ]),
        ),
      ),
    );
  if (tab === 2) body = channelList();
  if (tab === 3)
    body = card(
      "Outstanding commitments",
      (channelFilter
        ? '<div class="pad">' +
          pair(...channelFilter.map((e) => e.Chain)) +
          " " +
          act("tab:3", "Show all") +
          "</div>"
        : "") +
        `<div class="pad"><p>Source commitments can outlive a reader restart. A receipt without an acknowledgement hash requires investigation. An unreceived packet needs a fresh deadline and proof check.</p>${links.some((l) => !l.Open || l.Issues?.length) ? '<p class="warn">Partial coverage · some channel queries are unavailable.</p>' : ""}</div><div id="results">${packetList()}</div>`,
    );
  if (tab === 4)
    body = card(
      "Operator requests",
      table(
        ["Created", "Action", "Path", "Sequence", "Status", "ID"],
        [...f.Jobs]
          .reverse()
          .map((j) =>
            tr("job:" + j.ID, [
              new Date(j.Created).toLocaleString(),
              label(j.Intent.Action),
              pair(j.Intent.From, j.Intent.To),
              esc(j.Intent.Sequence) || "—",
              badge(jobState(j), "dim"),
              esc(j.ID.slice(0, 8)),
            ]),
          ),
      ),
    );
  $("view").innerHTML = (tab !== 4 ? filters : "") + body;
  $("tabs").querySelector(".on")?.setAttribute("aria-current", "page");
  if (focusKey || focusId === "scope") {
    const el = focusKey
      ? Array.from(document.querySelectorAll("[data-act]")).find(
          (e) => e.dataset.act === focusKey && e.className === focus.className,
        )
      : $("scope");
    (el || $("tabs").querySelector(".on"))?.focus({ preventScroll: true });
  }
  if ($("scope"))
    $("scope").onchange = (e) => {
      scope = e.target.value;
      channelFilter = null;
      render();
    };
  if ($("search"))
    $("search").oninput = (e) => {
      search = e.target.value;
      $("results").innerHTML = packetList();
    };
}
const label = (a) =>
  ({
    open: "Open transfer channel",
    update: "Update client",
    recover: "Receive or timeout",
    ack: "Relay acknowledgement",
  })[a] || "Unknown";
const jobState = (j) =>
  j.State === "Draft" && Date.parse(j.Expires) <= Date.now()
    ? "Expired"
    : j.State;
let proposed, selected, channelFilter;
function panel(k, t, body) {
  $("detail").innerHTML =
    `<div class="eyebrow">${k}</div><h2>${t}</h2>${body}<p role="alert" class="error" id="err"></p>`;
  if (!$("panel").open) $("panel").showModal();
}
function action(key) {
  let [kind, arg] = key.split(":"),
    i = Number(arg);
  if (kind === "tab") {
    if (tab === 3 || i !== 3) channelFilter = null;
    $("panel").close();
    tab = i;
    render();
    $("tabs").querySelector(".on")?.focus({ preventScroll: true });
    return;
  }
  if (kind === "node") {
    const n = f.Nodes[i],
      list = links.filter((l) => l.Ends.some((e) => e.Chain === n.ID));
    panel(
      "STREAMER",
      esc(n.Name),
      row("Chain ID", esc(n.ID)) +
        row("Status", healthy(n)) +
        row("Mode", esc(n.Mode)) +
        row("Height", fmt(n.Height)) +
        (n.Proof ? row("Proof height", fmt(n.Proof)) : "") +
        (n.Problem ? `<p class="warn">${esc(n.Problem)}</p>` : "") +
        (n.Mode === "embedded"
          ? row("Proof source", "Local IBC store") +
            row("Submission", "Reader mempool") +
            row("RPC fallback", "Disabled")
          : "") +
        (["ibc-only", "proof-only"].includes(n.Mode)
          ? row("P2P blocks", fmt(n.P2P)) +
            row("RPC fallback blocks", fmt(n.Fallback)) +
            row("Check failures", fmt(n.Failures))
          : "") +
        (["standby", "proof-only"].includes(n.Mode)
          ? "<p>Header and state proofs only. Packet timing is unavailable.</p>"
          : row("Events in window", n.Events) +
            row(
              "Gaps / rejected / evicted",
              [n.Gaps, n.Rejected, n.Evicted].join(" / "),
            )) +
        row("Execution adapter", n.Signer ? "Configured" : "Off") +
        "<h3>Monitored channels</h3>" +
        (list
          .map((l) =>
            act(
              "link:" + f.Links.indexOf(l),
              pair(...l.Ends.map((e) => e.Chain)) + " " + health(l),
              "item",
            ),
          )
          .join("") || "<p>No monitored paths.</p>"),
    );
  }
  if (kind === "link") {
    let l = f.Links[i],
      ok = issues(l) === "Active";
    panel(
      "ICS-20 / UNORDERED",
      pair(...l.Ends.map((e) => e.Chain)),
      row("Channel clients", health(l)) +
        row("Route", esc(routeState(l))) +
        l.Ends.map((e, j) => {
          let d = l.Directions[j];
          return (
            "<h3>" +
            name(e.Chain) +
            "</h3>" +
            row("Transfer port", esc(e.Channel)) +
            row("Connection", esc(e.Connection) || "—") +
            row("Light client", esc(e.Client) || "—") +
            row("Client status", esc(e.Status || e.Problem)) +
            row("Trusted height", esc(e.ClientHeight) || "—") +
            maintenance(e) +
            (d.ready
              ? row(
                  "Sent / received / ack",
                  [d.sent, d.received, d.acknowledged].join(" / "),
                ) +
                row(
                  "Timeouts / error acks",
                  d.timeouts + " / " + d.error_acks,
                ) +
                row(
                  "Median / p95 receive",
                  ms(d.median_ms) + " / " + ms(d.p95_ms),
                ) +
                row("Median acknowledgement", ms(d.ack_median_ms)) +
                row("Timing samples", d.timed) +
                row("Modeled median headroom", ms(d.median_margin_ms))
              : "<p>Packet timing unavailable for this direction.</p>") +
            (ok ? act("update:" + i + "-" + j, "Prepare client update") : "")
          );
        }).join("") +
        (l.Issues || []).map((s) => `<p class="warn">${esc(s)}</p>`).join("") +
        (issues(l) === "Expired"
          ? '<div class="callout">Expired client. Review chain recovery or create a replacement path. Ordinary updates cannot revive it.</div>'
          : "") +
        "<p>Timings cover matched events across all relayers in the rolling reader window. Modeled headroom assumes 250 ms of work after proof availability.</p>" +
        act("filter:" + i, "Review outstanding packets", "primary"),
    );
  }
  if (kind === "filter") {
    scope = "All networks";
    search = "";
    channelFilter = f.Links[i].Ends;
    action("tab:3");
  }
  if (kind === "update") {
    const [k, j] = arg.split("-").map(Number),
      e = f.Links[k].Ends;
    review({
      Action: "update",
      From: e[j].Chain,
      To: e[1 - j].Chain,
      Channel: e[j].Channel,
      Sequence: "",
    });
  }
  if (kind === "new") {
    panel(
      "NEW CONNECTION",
      "Connect networks",
      '<p>Request two Tendermint clients, a connection and an unordered ICS-20 transfer channel. Signers must check for existing paths before creating any objects.</p><label for="pair">Allowed pair</label><select id="pair">' +
        f.Pairs.map(
          (p, i) =>
            `<option value="${i}">${name(p[0])} ↔ ${name(p[1])}</option>`,
        ).join("") +
        "</select>" +
        row("Ports", "transfer ↔ transfer") +
        row("Version", "ics20-1") +
        act("pair", "Review connection", "primary"),
    );
  }
  if (kind === "pair") {
    const [From, To] = f.Pairs[Number($("pair").value)];
    review({ Action: "open", From, To, Channel: "", Sequence: "" });
  }
  if (kind === "packet") {
    const p = packets[i],
      l = links.find((l) =>
        l.Ends.some((e) => e.Chain === p.From && e.Channel === p.Channel),
      );
    const a =
      p.State === "Relay acknowledgement"
        ? "ack"
        : p.State === "Receive or timeout"
          ? "recover"
          : "";
    proposed = {
      From: p.From,
      To: p.To,
      Channel: p.Channel,
      Sequence: p.Sequence,
      Action: a,
    };
    panel(
      "PACKET #" + esc(p.Sequence),
      name(p.From) + " → " + name(p.To),
      row("Source", esc(p.Channel)) +
        row("Destination", esc(p.Destination)) +
        row("Evidence", esc(p.State)) +
        row("Channel", health(l)) +
        (a && issues(l) === "Active"
          ? "<p>The chain adapters must recheck the commitment and receipt, fetch the original packet, and verify the required proof. A timeout requires an elapsed deadline on the destination and proof of non-receipt.</p>" +
            act("preview", "Review " + label(a).toLowerCase(), "primary")
          : '<div class="callout">Recovery blocked. Verify both clients, the receipt and acknowledgement commitment at fresh heights. Check retained transaction results for the original packet. Do not retry a received transfer.</div>'),
    );
  }
  if (kind === "preview") review(proposed);
  if (kind === "job") {
    let j = f.Jobs.find((v) => v.ID === arg);
    selected = j.ID;
    const enabled =
      f.Enabled &&
      j.Budgets.every((b) => f.Nodes.some((n) => n.ID === b.Chain && n.Signer));
    const draft = jobState(j) === "Draft",
      pending = ["Pending", "Reconciling"].includes(j.State);
    panel(
      "REQUEST · " + esc(j.ID.slice(0, 8)),
      label(j.Intent.Action),
      summary(j.Intent) +
        row("State", badge(jobState(j), "dim")) +
        row("Approval expires", clock(j.Expires)) +
        j.Budgets.map((b) =>
          row(
            name(b.Chain) + " fee limit",
            b.Limit === "0" ? "Disabled" : esc(b.Limit + " " + b.Denom),
          ),
        ).join("") +
        (j.Reports || [])
          .map(
            (v) =>
              row(name(v.Chain), esc(v.State)) +
              (v.Hashes || [])
                .map((h) => '<p class="mono">' + esc(h) + "</p>")
                .join(""),
          )
          .join("") +
        (enabled && (draft || pending)
          ? '<label for="auth">Operator authorization</label><input type="password" id="auth" autocomplete="off">' +
            act(
              draft ? "execute" : "status",
              draft ? "Approve capped execution" : "Reconcile receipts",
              "primary",
            )
          : !enabled
            ? "<p>Signing is disabled. Configure dedicated chain adapters, fee caps and an operator token to request execution.</p>"
            : "") +
        (draft ? act("cancel", "Cancel draft", "") : ""),
    );
  }
  if (["draft", "execute", "status", "cancel"].includes(kind)) submit(kind);
}
function summary(i) {
  return (
    row("Source", name(i.From)) +
    row("Counterparty", name(i.To)) +
    (i.Channel ? row("Channel", esc(i.Channel)) : "") +
    (i.Sequence ? row("Sequence", esc(i.Sequence)) : "")
  );
}
function review(i) {
  proposed = i;
  panel(
    "REVIEW",
    label(i.Action),
    summary(i) +
      f.Nodes.filter(
        (n) =>
          n.ID === i.From ||
          (["open", "recover"].includes(i.Action) && n.ID === i.To),
      )
        .map((n) =>
          row(
            name(n.ID) + " fee cap",
            n.Signer ? esc(n.MaxFee + " " + n.Denom) : "No signer",
          ),
        )
        .join("") +
      "<p>Drafts expire after 10 minutes. Saving a draft does not sign a transaction.</p>" +
      act("draft", "Save request", "primary"),
  );
}
async function submit(cmd) {
  if (busy) return;
  busy = true;
  try {
    const headers = {
      "Content-Type": "application/json",
      "X-Streamer": "admin",
    };
    if ($("auth")) {
      headers.Authorization = "Bearer " + $("auth").value;
      $("auth").value = "";
    }
    const r = await fetch("/api/request", {
      method: "POST",
      headers,
      body: JSON.stringify(
        cmd === "draft"
          ? { Command: cmd, Intent: proposed }
          : { Command: cmd, ID: selected },
      ),
    });
    if (!r.ok) throw Error(await r.text());
    let j = await r.json();
    f.Jobs = f.Jobs.filter((v) => v.ID !== j.ID).concat(j);
    render();
    action("job:" + j.ID);
  } catch (e) {
    if ($("err")) $("err").textContent = e.message;
  } finally {
    busy = false;
  }
}
document.addEventListener("click", (e) => {
  let v = e.target.closest("[data-act]");
  if (v) action(v.dataset.act);
});
document.addEventListener("keydown", (e) => {
  if (
    (e.key === "Enter" || e.key === " ") &&
    ["tr", "g"].includes(e.target.tagName.toLowerCase()) &&
    e.target.dataset.act
  ) {
    e.preventDefault();
    action(e.target.dataset.act);
  }
});
$("open").onclick = () => action("new");
$("close").onclick = () => $("panel").close();
async function refresh() {
  if (
    busy ||
    $("panel").open ||
    ["search", "scope"].includes(document.activeElement?.id)
  )
    return;
  try {
    const r = await fetch("/api/fleet", { cache: "no-store" });
    if (!r.ok) throw Error();
    const data = await r.json();
    if ($("panel").open || busy) return;
    disconnected = Date.now() - Date.parse(data.At) > 20000;
    f = data;
    render();
    $("notice").textContent =
      Date.now() - Date.parse(f.At) > 20000
        ? "Reader data is stale. Recheck before taking action."
        : "";
  } catch {
    disconnected = true;
    render();
    $("notice").textContent =
      "Console unavailable · showing the last successful refresh.";
  }
}
$("refresh").onclick = refresh;
refresh();
setInterval(refresh, 6500);
