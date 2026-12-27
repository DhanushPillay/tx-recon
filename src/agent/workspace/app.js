"use strict";

// All untrusted strings (merchant ids, narrations, references) are written
// with textContent through el(); this file never assigns raw HTML strings.

const state = {
  summary: null,
  filter: "OPEN",
  cases: [],
  query: "",
  selectedId: null,
  loadingCases: false,
  queueError: null,
  caseRequestSeq: 0,
};

const FILTER_ORDER = ["OPEN", "ALL"];

const $ = (id) => document.getElementById(id);

function el(tag, options = {}, children = []) {
  const node = document.createElement(tag);
  if (options.className) node.className = options.className;
  if (options.text !== undefined && options.text !== null) node.textContent = String(options.text);
  if (options.attrs) {
    for (const [key, value] of Object.entries(options.attrs)) {
      if (value === true) node.setAttribute(key, "");
      else if (value !== false && value !== null && value !== undefined) node.setAttribute(key, String(value));
    }
  }
  if (options.dataset) {
    for (const [key, value] of Object.entries(options.dataset)) node.dataset[key] = String(value);
  }
  const list = Array.isArray(children) ? children : [children];
  for (const child of list) {
    if (child === null || child === undefined || child === false) continue;
    if (typeof child === "string" || typeof child === "number") {
      node.appendChild(document.createTextNode(String(child)));
    } else {
      node.appendChild(child);
    }
  }
  return node;
}

function clear(node) {
  while (node.firstChild) node.removeChild(node.firstChild);
}

function formatPaise(paise) {
  if (paise === null || paise === undefined) return "—";
  const negative = paise < 0;
  const abs = Math.abs(paise);
  const rupees = Math.floor(abs / 100);
  const remainder = abs % 100;
  const grouped = String(rupees).replace(/\B(?=(\d{3})+(?!\d))/g, ",");
  const body = "₹" + grouped + "." + String(remainder).padStart(2, "0");
  return negative ? "-" + body : body;
}

function statusTone(status) {
  if (status === "MATCHED") return "tone-matched";
  if (status === "EXCEPTION_FEE_MISMATCH") return "tone-warn";
  if (status === "EXCEPTION_CURRENCY_MISMATCH" || status === "EXCEPTION_REVERSAL") return "tone-violet";
  if (
    status === "EXCEPTION_DUPLICATE_SETTLEMENT" ||
    status === "EXCEPTION_DUPLICATE_WEBHOOK" ||
    status === "EXCEPTION_INVALID" ||
    status === "EXCEPTION_MISSING_WEBHOOK"
  ) {
    return "tone-danger";
  }
  if (
    status === "PENDING_RECONCILIATION" ||
    status === "EXCEPTION_LATE_UNRESOLVED" ||
    status === "EXCEPTION_MISSING_BANK_STATEMENT"
  ) {
    return "tone-info";
  }
  return "";
}

function confidenceTone(confidence) {
  if (confidence === "high") return "conf-high";
  if (confidence === "medium") return "conf-medium";
  return "conf-low";
}

function statusChip(status) {
  return el("span", { className: `chip ${statusTone(status)}`, text: status });
}

function confidenceChip(confidence) {
  return el("span", {
    className: `chip ${confidenceTone(confidence)}`,
    text: `confidence: ${confidence}`,
  });
}

function moneyOrUnknown(paise) {
  return paise === null || paise === undefined ? "amount unknown" : formatPaise(paise);
}

function motionReduced() {
  return window.matchMedia("(prefers-reduced-motion: reduce)").matches;
}

async function getJson(url) {
  const response = await fetch(url, { headers: { Accept: "application/json" } });
  let body = null;
  try {
    body = await response.json();
  } catch (_error) {
    body = null;
  }
  if (!response.ok) {
    const message = body && body.error ? body.error : `Request failed (${response.status})`;
    throw new Error(message);
  }
  return body;
}

/* Header + filters */

function renderSnapshot(snapshot) {
  if (!snapshot) return;
  $("snapshot-id").textContent = snapshot.snapshot_id || "—";
  $("snapshot-batch").textContent = snapshot.batch_date || "not set";
  $("snapshot-count").textContent = String(snapshot.case_count ?? "—");
  $("snapshot-strip").title = snapshot.source || "";
}

function filterOptions() {
  const summary = state.summary;
  const options = [];
  if (!summary) {
    return [{ value: "OPEN", label: "OPEN", count: null }];
  }
  options.push({ value: "OPEN", label: "OPEN", count: summary.open_count });
  options.push({ value: "ALL", label: "ALL", count: summary.total });
  const seen = new Set(FILTER_ORDER);
  const counts = summary.status_counts || {};
  const statuses = Object.keys(counts).sort((a, b) => counts[b] - counts[a] || a.localeCompare(b));
  for (const status of statuses) {
    if (seen.has(status)) continue;
    seen.add(status);
    options.push({ value: status, label: status, count: counts[status] });
  }
  return options;
}

function renderFilters() {
  const container = $("filters");
  clear(container);
  for (const option of filterOptions()) {
    const button = el(
      "button",
      {
        className: "filter-chip",
        attrs: { type: "button", "aria-pressed": state.filter === option.value ? "true" : "false" },
      },
      [
        el("span", { text: option.label }),
        option.count === null ? null : el("span", { className: "count", text: option.count }),
      ],
    );
    button.addEventListener("click", () => {
      if (state.filter === option.value && !state.queueError) return;
      state.filter = option.value;
      renderFilters();
      loadQueue({ autoSelect: true });
    });
    container.appendChild(button);
  }
}

/* Queue */

function visibleCases() {
  const query = state.query.trim().toLowerCase();
  if (!query) return state.cases;
  return state.cases.filter((row) => {
    const haystack = [row.txn_id, row.merchant_id, row.instrument_type, row.currency, row.status]
      .filter((value) => value !== null && value !== undefined)
      .join(" ")
      .toLowerCase();
    return haystack.includes(query);
  });
}

function varianceText(row) {
  if (row.variance_paise === null || row.variance_paise === undefined) return "no fee variance";
  return `variance ${formatPaise(row.variance_paise)}`;
}

function renderQueue() {
  const list = $("queue-list");
  const status = $("queue-status");
  const count = $("queue-count");
  clear(list);
  status.classList.remove("error");
  $("retry-queue").hidden = true;

  if (state.loadingCases && state.cases.length === 0) {
    status.textContent = "Loading cases…";
    count.textContent = "";
    return;
  }
  if (state.queueError) {
    status.textContent = state.queueError;
    status.classList.add("error");
    $("retry-queue").hidden = false;
    count.textContent = "";
    list.appendChild(el("li", { className: "queue-list-empty", text: "Queue unavailable." }));
    return;
  }

  const rows = visibleCases();
  status.textContent = "";
  count.textContent = `${rows.length} of ${state.cases.length}`;

  if (state.cases.length === 0) {
    list.appendChild(el("li", { className: "queue-list-empty", text: "No cases for this filter." }));
    return;
  }
  if (rows.length === 0) {
    list.appendChild(
      el("li", {
        className: "queue-list-empty",
        text: `No cases match “${state.query.trim()}”.`,
      }),
    );
    return;
  }

  for (const row of rows) {
    const button = el("button", {
      className: "queue-item",
      attrs: { type: "button", "aria-current": row.txn_id === state.selectedId ? "true" : "false" },
    });
    const top = el("span", { className: "queue-item-top" }, [
      el("span", { className: "txn", text: row.txn_id }),
      statusChip(row.status),
    ]);
    const merchant = row.merchant_id || "unknown merchant";
    const instrument = row.instrument_type || "unknown instrument";
    const mid = el("span", { className: "queue-item-mid" }, [
      el("span", { text: `${merchant} · ${instrument}` }),
    ]);
    const bottom = el("span", { className: "queue-item-bottom" }, [
      el("span", { className: "amount", text: formatPaise(row.amount_paise) }),
      el("span", { text: varianceText(row) }),
    ]);
    button.appendChild(top);
    button.appendChild(mid);
    button.appendChild(bottom);
    button.addEventListener("click", () => {
      selectCase(row.txn_id, { scroll: window.matchMedia("(max-width: 900px)").matches });
    });
    list.appendChild(el("li", {}, [button]));
  }
}

async function loadQueue({ autoSelect = false } = {}) {
  state.loadingCases = true;
  state.queueError = null;
  renderQueue();
  try {
    const listing = await getJson(`/api/cases?status=${encodeURIComponent(state.filter)}`);
    state.cases = listing.cases || [];
    state.loadingCases = false;
    renderSnapshot(listing.snapshot);
    if (!state.summary) {
      try {
        state.summary = await getJson("/api/summary");
        renderSnapshot(state.summary.snapshot);
        renderFilters();
      } catch (_error) {
        // Queue works without the summary strip; chips keep the current filter.
      }
    }
    renderQueue();
    if (autoSelect && state.cases.length > 0) {
      const stillVisible = state.cases.some((row) => row.txn_id === state.selectedId);
      if (!stillVisible) {
        selectCase(state.cases[0].txn_id, { pulseQueue: false });
      }
    }
  } catch (error) {
    state.loadingCases = false;
    state.queueError = error.message || "Could not load cases.";
    renderQueue();
  }
}

/* Case selection */

async function selectCase(txnId, options = {}) {
  if (!txnId) return;
  state.selectedId = txnId;
  const seq = ++state.caseRequestSeq;
  try {
    window.history.replaceState(null, "", `#${encodeURIComponent(txnId)}`);
  } catch (_error) {
    // Hash update is a convenience; never block the investigation on it.
  }
  renderQueue();
  renderCaseLoading(txnId);
  try {
    const data = await getJson(`/api/cases/${encodeURIComponent(txnId)}`);
    if (seq !== state.caseRequestSeq) return;
    renderCase(data, options);
  } catch (error) {
    if (seq !== state.caseRequestSeq) return;
    renderCaseError(txnId, error.message || "Could not load this case.");
  }
}

function renderCaseLoading(txnId) {
  const pane = $("case-pane");
  clear(pane);
  pane.appendChild(
    el("div", { className: "empty-state", attrs: { role: "status", "aria-live": "polite" } }, [
      el("p", { className: "eyebrow", text: "Loading case" }),
      el("h2", { className: "mono", text: txnId }),
      el("p", { className: "muted", text: "Reading the pinned snapshot and recomputing the fee…" }),
    ]),
  );
}

function renderCaseError(txnId, message) {
  const pane = $("case-pane");
  clear(pane);
  const retry = el("button", { className: "btn", text: "Retry case", attrs: { type: "button" } });
  retry.addEventListener("click", () => selectCase(txnId));
  pane.appendChild(
    el("div", { className: "empty-state error", attrs: { role: "alert" } }, [
      el("p", { className: "eyebrow", text: "Case unavailable" }),
      el("h2", { className: "mono", text: txnId }),
      el("p", { className: "muted", text: message }),
      retry,
    ]),
  );
}

/* Case rendering */

function panel(step, title, children) {
  return el("section", { className: "panel" }, [
    el("div", { className: "panel-head" }, [
      el("span", { className: "step", text: step }),
      el("h3", { text: title }),
    ]),
    ...children,
  ]);
}

function legCard({ title, present, amountPaise, facts, rows, absentText }) {
  const card = el("div", { className: present ? "leg" : "leg absent" });
  card.appendChild(
    el("div", { className: "leg-head" }, [
      el("h4", { text: title }),
      el("span", {
        className: present ? "presence present" : "presence absent",
        text: present ? "present" : "absent",
      }),
    ]),
  );
  if (!present) {
    card.appendChild(el("p", { className: "leg-facts", text: absentText }));
    return card;
  }
  const unknown = amountPaise === null || amountPaise === undefined;
  card.appendChild(
    el("p", {
      className: unknown ? "leg-amount unknown" : "leg-amount",
      text: moneyOrUnknown(amountPaise),
    }),
  );
  const factList = el("div", { className: "leg-facts" });
  for (const fact of facts) {
    if (fact) factList.appendChild(el("span", { text: fact }));
  }
  card.appendChild(factList);
  if (rows && rows.length > 0) {
    const rowList = el("div", { className: "leg-rows" });
    for (const row of rows) rowList.appendChild(el("span", { text: row }));
    card.appendChild(rowList);
  }
  return card;
}

function evidenceTimeline(data) {
  const webhook = data.case.webhook;
  const webhookFacts = webhook
    ? [
        `date ${webhook.date || "unknown"}`,
        `instrument ${webhook.instrument_type || "unknown"}`,
        `merchant ${webhook.merchant_id || "unknown"}`,
        `currency ${webhook.currency || "NULL / unknown"}`,
      ]
    : [];
  const webhookCard = legCard({
    title: "Gateway webhook",
    present: Boolean(webhook),
    amountPaise: webhook ? webhook.amount_paise : null,
    facts: webhookFacts,
    rows: webhook && webhook.reference ? [`ref ${webhook.reference}`] : [],
    absentText:
      "No webhook row in this snapshot. Gross amount, instrument and merchant are unknown; the agent will not invent them.",
  });

  const settlements = data.case.settlements || [];
  const folded = data.folded_settlement;
  const settlementRows = settlements.map(
    (row) => `${formatPaise(row.amount_paise)} · ${row.date || "date —"} · ref ${row.reference || "—"}`,
  );
  if (folded && folded.row_count > 1) {
    settlementRows.unshift(
      `${folded.row_count} rows · ${folded.distinct_count} distinct · ${folded.collapsed_count} collapsed` +
        (folded.partial ? " · multiple rows summed" : ""),
    );
  }
  const settlementCard = legCard({
    title: "Settlement file",
    present: settlements.length > 0,
    amountPaise: folded ? folded.total_paise : null,
    facts: folded
      ? [
          `effective date ${folded.effective_date || "unknown"}`,
          `instrument ${folded.instrument_type || "unknown"}`,
          `merchant ${folded.merchant_id || "unknown"}`,
          `currency ${folded.currency || "NULL / unknown"}`,
          folded.bank_ref_ids.length ? `bank refs ${folded.bank_ref_ids.join(", ")}` : null,
        ].filter(Boolean)
      : [],
    rows: settlementRows,
    absentText:
      "No settlement row in this snapshot. The fee variance cannot be computed against real settled money.",
  });

  const bankRows = data.case.bank_rows || [];
  const bankRowLines = bankRows.map(
    (row) => `${formatPaise(row.amount_paise)} · ${row.date || "date —"} · ${row.note || "no narrative"}`,
  );
  const bankTotal = bankRows.reduce((sum, row) => sum + (row.amount_paise || 0), 0);
  const bankCard = legCard({
    title: "Bank statement",
    present: bankRows.length > 0,
    amountPaise: bankRows.length ? bankTotal : null,
    facts: bankRows.length ? [`${bankRows.length} linked statement row(s)`] : [],
    rows: bankRowLines,
    absentText:
      "No bank statement evidence is linked to this transaction in this snapshot. Absence is reported, not assumed.",
  });

  return panel("01", "Evidence timeline", [el("div", { className: "legs" }, [webhookCard, settlementCard, bankCard])]);
}

function ledgerRow(label, value, options = {}) {
  return [
    el("dt", { text: label, className: options.strong ? "row-strong" : "" }),
    el("dd", { text: value, className: options.tone ? options.tone : "" }),
  ];
}

function feeLedger(data) {
  const quote = data.fee_quote;
  const folded = data.folded_settlement;
  const children = [];
  if (!quote) {
    let reason;
    if (!data.case.webhook) {
      reason =
        "No fee quote: the gateway webhook leg is absent, so gross amount and instrument are unknown.";
    } else if (data.case.webhook.amount_paise === null || data.case.webhook.amount_paise === undefined) {
      reason = "No fee quote: the gateway webhook carries no gross amount.";
    } else {
      reason =
        "No fee quote: FeeEngine needs a non-negative gross amount and a known instrument; negative or reversal amounts are parked and not fee-quoted.";
    }
    children.push(el("p", { className: "no-quote", text: reason }));
    if (folded) {
      const list = el("dl", { className: "ledger settled-only" });
      for (const node of ledgerRow("Settled total (folded)", formatPaise(folded.total_paise), {
        strong: true,
      })) {
        list.appendChild(node);
      }
      children.push(list);
    }
    return panel("02", "Fee math ledger", children);
  }

  const ledger = el("dl", { className: "ledger" });
  const rows = [
    ledgerRow("Gross amount (webhook)", formatPaise(quote.gross_paise)),
    ledgerRow("Rate card", `${quote.rate_version} · ${quote.rate_bps} bps`),
    ledgerRow(
      "Instrument",
      quote.instrument_known ? quote.instrument_type : `${quote.instrument_type} (unknown — default rate)`,
    ),
    ledgerRow(
      "Fee date used",
      `${quote.date_used || "none"} · from ${quote.date_source}` +
        (quote.date_in_rate_history ? "" : " · outside rate-card history"),
    ),
    ledgerRow("Fee before GST (MDR)", formatPaise(quote.fee_before_gst_paise)),
    ledgerRow("GST on fee", formatPaise(quote.gst_paise)),
    ledgerRow("Total fee (MDR + GST)", formatPaise(quote.fee_paise)),
    ledgerRow("Expected net settlement", formatPaise(quote.net_paise), { strong: true }),
    ledgerRow("Tolerance", `± ${formatPaise(quote.tolerance_paise)}`),
  ];

  if (folded) {
    rows.push(ledgerRow("Settled total (folded)", formatPaise(folded.total_paise)));
  } else {
    rows.push(ledgerRow("Settled total", "no settlement row"));
  }

  if (data.variance_paise === null || data.variance_paise === undefined) {
    rows.push(ledgerRow("Variance (expected net − settled)", "—"));
    rows.push(ledgerRow("Within tolerance", "unknown"));
  } else {
    const variance = data.variance_paise;
    let varianceTone = "tone-good";
    if (data.within_tolerance === false) varianceTone = "tone-bad";
    if (data.within_tolerance === null || data.within_tolerance === undefined) varianceTone = "tone-warn";
    const direction =
      variance > 0 ? "settled short" : variance < 0 ? "settled above" : "exact";
    rows.push(
      ledgerRow("Variance (expected net − settled)", `${formatPaise(variance)} · ${direction}`, {
        tone: varianceTone,
      }),
    );
    rows.push(
      ledgerRow(
        "Within tolerance",
        data.within_tolerance === true ? "yes" : data.within_tolerance === false ? "no" : "unknown",
        { tone: varianceTone, strong: true },
      ),
    );
  }

  for (const node of rows) ledger.appendChild(node);
  children.push(ledger);

  const notes = [];
  if (quote.date_source !== "settlement") {
    notes.push("No settlement date was available, so the fee card was selected from the webhook date.");
  }
  if (!quote.instrument_known) {
    notes.push("Instrument is not in INSTRUMENT_TYPES; FeeEngine fell back to its default rate.");
  }
  if (!quote.date_in_rate_history) {
    notes.push("The fee date is outside the earliest rate card's history.");
  }
  if (!folded) {
    notes.push("Without a settlement row the variance and tolerance check stay unknown.");
  }
  if (notes.length > 0) {
    children.push(el("p", { className: "ledger-note", text: notes.join(" ") }));
  }
  return panel("02", "Fee math ledger", children);
}

function jumpToEvidence(ref) {
  const pane = $("case-pane");
  const items = pane.querySelectorAll(".evidence-item");
  for (const item of items) {
    if (item.dataset.ref !== ref) continue;
    item.classList.add("highlight");
    window.setTimeout(() => item.classList.remove("highlight"), 1800);
    item.scrollIntoView({ behavior: motionReduced() ? "auto" : "smooth", block: "center" });
    item.focus({ preventScroll: true });
    return;
  }
}

function dossierPanel(data) {
  const dossier = data.dossier;
  const verified = data.verification && data.verification.ok;
  const evidenceIndex = new Map();
  (data.evidence || []).forEach((item, index) => {
    evidenceIndex.set(item.ref_id, { index: index + 1, ref: item });
  });

  const dossierBody = el("div", { className: verified ? "dossier" : "dossier invalid" });
  dossierBody.appendChild(
    el("div", { className: "dossier-top" }, [
      el("span", { className: "composer-tag", text: `composer: ${dossier.composer || "unknown"}` }),
      confidenceChip(dossier.confidence),
      el("span", { className: "chip", text: "agent proposes · human decides" }),
    ]),
  );
  dossierBody.appendChild(el("h4", { className: "root-cause", text: dossier.root_cause }));
  dossierBody.appendChild(el("p", { className: "dossier-summary", text: dossier.summary }));

  const findings = el("ol", { className: "findings" });
  for (const finding of dossier.findings || []) {
    const citations = el("div", { className: "citations" });
    for (const ref of finding.evidence_refs || []) {
      const known = evidenceIndex.get(ref);
      if (known) {
        const chip = el("button", {
          className: "cite-chip",
          attrs: {
            type: "button",
            "aria-label": `Show evidence: ${known.ref.label}`,
            title: known.ref.label,
          },
          text: `E${known.index} · ${known.ref.source}`,
        });
        chip.addEventListener("click", () => jumpToEvidence(ref));
        citations.appendChild(chip);
      } else {
        citations.appendChild(
          el("span", {
            className: "cite-chip unresolved",
            text: `unresolved · ${ref}`,
            attrs: { title: "This citation does not resolve in the snapshot." },
          }),
        );
      }
    }
    const head = el("div", { className: "finding-head" }, [
      el("span", { className: "finding-label", text: finding.label }),
      finding.amount_paise === null || finding.amount_paise === undefined
        ? null
        : el("span", { className: "finding-amount", text: formatPaise(finding.amount_paise) }),
    ]);
    findings.appendChild(
      el("li", { className: "finding" }, [head, el("p", { text: finding.detail }), citations]),
    );
  }
  dossierBody.appendChild(findings);

  dossierBody.appendChild(
    el("div", { className: "next-step" }, [
      el("p", { className: "eyebrow", text: "Recommended next step" }),
      el("p", { text: dossier.recommended_next_step }),
      el("p", {
        className: "next-step-note",
        text: "A named human maker and a different checker decide any change. The agent cannot change a verdict.",
      }),
    ]),
  );

  const unresolved = dossier.unresolved_questions || [];
  const unresolvedBlock = el("div", { className: "unresolved" }, [
    el("h4", { text: "Unresolved questions" }),
    unresolved.length === 0
      ? el("p", { className: "muted", text: "None recorded." })
      : el(
          "ul",
          {},
          unresolved.map((question) => el("li", { text: question })),
        ),
  ]);
  dossierBody.appendChild(unresolvedBlock);

  let alert = null;
  if (!verified) {
    const errors = (data.verification && data.verification.errors) || ["Verification failed."];
    alert = el("div", { className: "verify verify-fail", attrs: { role: "alert" } }, [
      el("strong", { text: "Verifier rejected this dossier — do not trust it until fixed." }),
      el("ul", {}, errors.map((message) => el("li", { text: message }))),
    ]);
  }
  return el("section", { className: "panel" }, [
    el("div", { className: "panel-head" }, [
      el("span", { className: "step", text: "03" }),
      el("h3", { text: "Agent dossier" }),
    ]),
    ...(alert ? [alert] : []),
    dossierBody,
  ]);
}

function evidencePanel(data) {
  const list = el("ol", { className: "evidence-list" });
  (data.evidence || []).forEach((item, index) => {
    const top = el("div", { className: "evidence-top" }, [
      el("span", { className: "evidence-index", text: `E${index + 1}` }),
      el("span", { className: "source-tag", text: item.source }),
      el("span", { className: "evidence-label", text: item.label }),
      item.amount_paise === null || item.amount_paise === undefined
        ? null
        : el("span", { className: "evidence-amount", text: formatPaise(item.amount_paise) }),
    ]);
    list.appendChild(
      el(
        "li",
        {
          className: "evidence-item",
          // tabindex so citation jumps can move focus here; refs are stable ids.
          attrs: { tabindex: "-1", "aria-label": `Evidence ${index + 1}: ${item.label}` },
          dataset: { ref: item.ref_id },
        },
        [top, el("p", { className: "evidence-detail", text: item.detail })],
      ),
    );
  });
  return panel("04", "Evidence index", [list]);
}

function toolTrace(data) {
  const trace = data.tool_trace || [];
  return el("details", { className: "trace" }, [
    el("summary", { text: `Tool trace · ${trace.length} read-only steps` }),
    el("ol", { className: "mono small" }, trace.map((step) => el("li", { text: step }))),
  ]);
}

function renderCase(data, options = {}) {
  const pane = $("case-pane");
  clear(pane);
  const summary = data.summary || {};
  const dossier = data.dossier;

  const head = el("header", { className: "case-head" }, [
    el("div", {}, [
      el("p", { className: "eyebrow", text: "Case file" }),
      el("h2", { text: data.case.txn_id }),
      el(
        "p",
        {
          className: "case-meta",
          text: [
            summary.merchant_id || "unknown merchant",
            summary.instrument_type || "unknown instrument",
            summary.currency || "currency NULL / unknown",
            summary.transacted_at ? `webhook ${summary.transacted_at}` : "no webhook date",
          ].join(" · "),
        },
      ),
    ]),
    el("div", { className: "case-tags" }, [
      statusChip(dossier.status_at_snapshot),
      confidenceChip(dossier.confidence),
    ]),
  ]);

  const readonlyNote = el("p", { className: "readonly-note" }, [
    "Read-only investigation of snapshot",
    el("span", { className: "mono", text: data.snapshot.snapshot_id }),
    "· the agent cannot change a verdict.",
  ]);

  const verified = data.verification && data.verification.ok;
  const verifyBanner = verified
    ? el("div", { className: "verify verify-ok", attrs: { role: "status" } }, [
        el("strong", { text: "Verifier passed" }),
        "Every paise figure matches a tool result and every citation resolves in this snapshot.",
      ])
    : null;

  const article = el("article", { className: "case-file" }, [
    head,
    readonlyNote,
    ...(verifyBanner ? [verifyBanner] : []),
    evidenceTimeline(data),
    feeLedger(data),
    dossierPanel(data),
    evidencePanel(data),
    toolTrace(data),
  ]);

  pane.appendChild(article);
  pane.scrollTop = 0;

  if (options.scroll) {
    pane.scrollIntoView({ behavior: motionReduced() ? "auto" : "smooth", block: "start" });
    pane.focus({ preventScroll: true });
  }
}

/* Boot */

async function init() {
  const search = $("case-search");
  search.addEventListener("input", () => {
    state.query = search.value;
    renderQueue();
  });
  $("retry-queue").addEventListener("click", () => loadQueue({ autoSelect: true }));

  let initialTxn = null;
  if (window.location.hash.length > 1) {
    try {
      initialTxn = decodeURIComponent(window.location.hash.slice(1));
    } catch (_error) {
      initialTxn = null;
    }
  }
  if (initialTxn) state.selectedId = initialTxn;

  try {
    state.summary = await getJson("/api/summary");
    renderSnapshot(state.summary.snapshot);
    renderFilters();
  } catch (error) {
    $("queue-status").textContent = error.message || "Could not load snapshot summary.";
    $("queue-status").classList.add("error");
    renderFilters();
  }

  await loadQueue({ autoSelect: !initialTxn });
  if (initialTxn) {
    selectCase(initialTxn, { scroll: false });
  }
}

document.addEventListener("DOMContentLoaded", init);
