"""Generate a comprehensive beginner-to-expert guide and interview masterclass PDF for tx-recon.
Uses headless Edge to render pixel-perfect PDF with clean print layout.
"""

import os
import subprocess
import sys
from contextlib import suppress

HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>Transaction Reconciliation (tx-recon) - Complete Engineering & Interview Guide</title>
<style>
  @page {
    size: A4;
    margin: 18mm 16mm 18mm 16mm;
    @bottom-right {
      content: counter(page);
      font-size: 9pt;
      color: #64748b;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    }
  }

  body {
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
    color: #1e293b;
    line-height: 1.55;
    font-size: 10pt;
    margin: 0;
    padding: 0;
  }

  /* Cover / Title styling */
  .cover {
    page-break-after: always;
    padding-top: 40px;
    text-align: center;
  }
  .cover-badge {
    display: inline-block;
    padding: 6px 14px;
    background: #e0f2fe;
    color: #0369a1;
    border-radius: 9999px;
    font-weight: 700;
    font-size: 9pt;
    letter-spacing: 0.05em;
    text-transform: uppercase;
    margin-bottom: 24px;
  }
  .cover h1 {
    font-size: 28pt;
    font-weight: 800;
    color: #0f172a;
    line-height: 1.2;
    margin: 0 0 16px 0;
  }
  .cover-subtitle {
    font-size: 13pt;
    color: #475569;
    max-width: 650px;
    margin: 0 auto 30px auto;
    line-height: 1.5;
  }
  .cover-meta {
    border-top: 2px solid #e2e8f0;
    border-bottom: 2px solid #e2e8f0;
    padding: 18px 0;
    margin: 40px auto 40px auto;
    display: flex;
    justify-content: space-around;
    max-width: 650px;
    font-size: 9.5pt;
  }
  .cover-meta-item {
    text-align: center;
  }
  .cover-meta-item span {
    display: block;
    color: #64748b;
    font-size: 8pt;
    text-transform: uppercase;
    font-weight: 600;
  }
  .cover-meta-item strong {
    color: #0f172a;
    font-size: 10pt;
  }

  .cover-toc-box {
    background: #f8fafc;
    border: 1px solid #cbd5e1;
    border-radius: 8px;
    padding: 20px;
    text-align: left;
    max-width: 650px;
    margin: 0 auto;
  }
  .cover-toc-box h3 {
    margin: 0 0 12px 0;
    font-size: 11pt;
    color: #0f172a;
    border-bottom: 1px solid #e2e8f0;
    padding-bottom: 6px;
  }
  .cover-toc-grid {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 8px 16px;
    font-size: 9pt;
    color: #334155;
  }

  /* Headings */
  h1, h2, h3, h4 {
    color: #0f172a;
    font-weight: 700;
    page-break-after: avoid;
  }
  h2 {
    font-size: 16pt;
    border-bottom: 2px solid #0d9488;
    padding-bottom: 5px;
    margin-top: 28px;
    margin-bottom: 12px;
  }
  h3 {
    font-size: 12pt;
    color: #0d9488;
    margin-top: 18px;
    margin-bottom: 8px;
  }
  h4 {
    font-size: 10.5pt;
    color: #1e293b;
    margin-top: 12px;
    margin-bottom: 4px;
  }

  p {
    margin: 0 0 10px 0;
  }

  ul, ol {
    margin: 0 0 10px 0;
    padding-left: 20px;
  }
  li {
    margin-bottom: 4px;
  }

  /* Callout boxes */
  .callout {
    border-left: 4px solid #0d9488;
    background: #f0fdfa;
    padding: 10px 14px;
    margin: 12px 0;
    border-radius: 0 6px 6px 0;
    font-size: 9.5pt;
  }
  .callout-warning {
    border-left-color: #f59e0b;
    background: #fffbeb;
  }
  .callout-danger {
    border-left-color: #ef4444;
    background: #fef2f2;
  }
  .callout-info {
    border-left-color: #3b82f6;
    background: #eff6ff;
  }
  .callout-title {
    font-weight: 700;
    margin-bottom: 4px;
    color: #0f172a;
    display: flex;
    align-items: center;
    gap: 6px;
  }

  /* Tables */
  table {
    width: 100%;
    border-collapse: collapse;
    margin: 14px 0;
    font-size: 8.8pt;
    page-break-inside: avoid;
  }
  th {
    background: #0f172a;
    color: #ffffff;
    font-weight: 600;
    text-align: left;
    padding: 7px 10px;
    border: 1px solid #0f172a;
  }
  td {
    padding: 6px 10px;
    border: 1px solid #cbd5e1;
    vertical-align: top;
  }
  tr:nth-child(even) td {
    background: #f8fafc;
  }

  /* Code blocks */
  pre {
    background: #0f172a;
    color: #e2e8f0;
    padding: 10px 14px;
    border-radius: 6px;
    font-family: "Cascadia Code", "Consolas", "Courier New", monospace;
    font-size: 8.2pt;
    line-height: 1.45;
    overflow-x: hidden;
    white-space: pre-wrap;
    margin: 10px 0;
    page-break-inside: avoid;
    border: 1px solid #1e293b;
  }
  code {
    font-family: "Cascadia Code", "Consolas", "Courier New", monospace;
    font-size: 8.8pt;
    background: #f1f5f9;
    color: #0f766e;
    padding: 1px 4px;
    border-radius: 3px;
    border: 1px solid #e2e8f0;
  }
  pre code {
    background: transparent;
    color: inherit;
    padding: 0;
    border: none;
    font-size: inherit;
  }

  /* Diagrams & Flowcharts */
  .diagram-box {
    background: #f8fafc;
    border: 1px solid #cbd5e1;
    border-radius: 6px;
    padding: 14px;
    margin: 14px 0;
    text-align: center;
    font-family: "Cascadia Code", monospace;
    font-size: 8.2pt;
    line-height: 1.4;
    page-break-inside: avoid;
  }

  /* Interview Q&A Cards */
  .qa-card {
    background: #ffffff;
    border: 1px solid #cbd5e1;
    border-left: 4px solid #0f766e;
    border-radius: 0 6px 6px 0;
    padding: 12px 16px;
    margin: 14px 0;
    page-break-inside: avoid;
  }
  .qa-q {
    font-size: 10.5pt;
    font-weight: 700;
    color: #0f172a;
    margin-bottom: 8px;
    display: flex;
    align-items: baseline;
    gap: 8px;
  }
  .qa-badge {
    background: #0f766e;
    color: #ffffff;
    font-size: 7.5pt;
    font-weight: 700;
    padding: 2px 7px;
    border-radius: 4px;
    text-transform: uppercase;
    white-space: nowrap;
  }
  .qa-badge-adv {
    background: #7c3aed;
  }
  .qa-badge-edge {
    background: #ea580c;
  }
  .qa-a {
    color: #334155;
    font-size: 9.3pt;
    line-height: 1.55;
  }
  .qa-a strong {
    color: #0f172a;
  }

  .page-break {
    page-break-before: always;
  }
</style>
</head>
<body>

<!-- ==================== COVER PAGE ==================== -->
<div class="cover">
  <div class="cover-badge">Enterprise Lakehouse & Fintech Engineering</div>
  <h1>Transaction Reconciliation Engine<br><span style="color:#0d9488;">(tx-recon)</span></h1>
  <div class="cover-subtitle">
    The Definitive Guide: From Zero-Knowledge Fintech Fundamentals to High-Throughput Apache Iceberg Lakehouse Architecture, State Machines, Data Contracts, and 30+ Principal Interview Questions.
  </div>

  <div class="cover-meta">
    <div class="cover-meta-item">
      <span>Domain</span>
      <strong>Fintech / Payments</strong>
    </div>
    <div class="cover-meta-item">
      <span>Architecture</span>
      <strong>Lakehouse (Iceberg + Nessie)</strong>
    </div>
    <div class="cover-meta-item">
      <span>Engines</span>
      <strong>PySpark 3.5 &amp; Redpanda</strong>
    </div>
    <div class="cover-meta-item">
      <span>Scale Tested</span>
      <strong>12.6 Million Transactions</strong>
    </div>
  </div>

  <div class="cover-toc-box">
    <h3>Table of Contents Overview</h3>
    <div class="cover-toc-grid">
      <div><strong>Part 1:</strong> The Reconciliation Problem (Zero Knowledge)</div>
      <div><strong>Part 2:</strong> The Three-Legged System Architecture</div>
      <div><strong>Part 3:</strong> Lakehouse &amp; WAP Design Patterns</div>
      <div><strong>Part 4:</strong> Exact Financial Math &amp; Rounding Rules</div>
      <div><strong>Part 5:</strong> Streaming, Dedup &amp; DLQ Reliability</div>
      <div><strong>Part 6:</strong> Data Hygiene, PAN Guard &amp; Idempotency</div>
      <div><strong>Part 7:</strong> Full Codebase Walkthrough by Module</div>
      <div><strong>Part 8:</strong> 30+ Comprehensive Interview Q&amp;A Bank</div>
    </div>
  </div>
</div>

<!-- ==================== PART 1 ==================== -->
<h2>Part 1: What is Transaction Reconciliation? (Zero-Knowledge Guide)</h2>

<h3>1.1 The Real-World Mystery of the Rs. 1,000 Payment</h3>
<p>
Imagine you run an e-commerce website in India (like Flipkart or Amazon). A customer buys a pair of headphones for <strong>Rs. 1,000</strong> using their Credit Card via Razorpay.
</p>
<p>
Immediately, the Razorpay payment gateway sends an automated message (a <strong>Webhook</strong>) to your server saying: <em>"Payment successful! We collected Rs. 1,000 from transaction TXN_12345."</em>
</p>
<p>
Two days later, your company's bank account receives a deposit. But when the finance accountant opens the bank portal and Razorpay's settlement report, the payout for that transaction is <strong>Rs. 976.40</strong>.
</p>

<div class="callout callout-info">
  <div class="callout-title">The Fundamental Question</div>
  Where did the remaining <strong>Rs. 23.60</strong> go? Is it theft? Is it an error? Did the gateway overcharge you?
</div>

<p>
The answer is: <strong>Merchant Discount Rate (MDR) and Goods &amp; Services Tax (GST)</strong>.
</p>
<ul>
  <li><strong>MDR (Gateway Cut):</strong> The gateway charges a negotiated fee for processing the card payment. In India, credit card MDR is commonly <strong>2.0%</strong> (200 basis points).<br>
  $$\text{MDR Fee} = \text{Rs. 1,000} \times 2.0\\% = \text{Rs. 20.00}$$</li>
  <li><strong>GST (Government Tax on Services):</strong> The Indian government levies <strong>18% GST</strong> on financial services fees.<br>
  $$\text{GST} = \text{Rs. 20.00} \times 18\\% = \text{Rs. 3.60}$$</li>
  <li><strong>Total Fee Deducted:</strong> $\text{Rs. 20.00} + \text{Rs. 3.60} = \text{Rs. 23.60}$.</li>
  <li><strong>Net Settlement Amount:</strong> $\text{Rs. 1,000.00} - \text{Rs. 23.60} = \\mathbf{\text{Rs. 976.40}}$.</li>
</ul>

<h3>1.2 Why is Reconciliation Hard in Practice?</h3>
<p>
If every transaction followed this exact math instantaneously, matching them would be trivial. However, modern high-scale payment processing deals with messy real-world complexities:
</p>
<ol>
  <li><strong>Massive Volume:</strong> Millions of transactions per day cannot be matched in Excel or a legacy relational database.</li>
  <li><strong>Cross-Midnight Cutoffs &amp; Bank Holidays:</strong> A payment authorized on Friday night at 23:58 might settle on Tuesday morning. A naive query matching calendar dates will trigger false "Missing Settlement" alerts.</li>
  <li><strong>Network Drops &amp; Disconnections:</strong> A customer's card is debited, but the internet drops before the gateway sends the webhook. The bank settles the funds days later, but the merchant never recorded the order (an orphaned settlement).</li>
  <li><strong>Split Instalments &amp; Partial Payouts:</strong> A merchant might be paid for one transaction in two separate instalments across two days.</li>
  <li><strong>Floating-Point Rounding Drift:</strong> Standard 64-bit IEEE-754 floating-point numbers in Python or SQL produce fractions like <code>0.1 + 0.2 = 0.30000000000000004</code>. Across 10 million transactions, tiny rounding discrepancies accumulate into lakhs of unaccounted rupees.</li>
  <li><strong>Overcharging &amp; Rate Slippage:</strong> Payment gateways occasionally apply standard card rates (200 bps) instead of negotiated enterprise rates (180 bps), silently draining merchant profits.</li>
</ol>

<hr>

<!-- ==================== PART 2 ==================== -->
<h2>Part 2: The Three-Legged Reconciliation Architecture</h2>

<div class="diagram-box">
┌─────────────────────────────────────────────────────────────────────────────────┐
│                           THREE-LEGGED ARCHITECTURE                             │
│                                                                                 │
│   LEG 1: Real-Time Webhooks           LEG 2: Daily Settlement Batch             │
│   (What the gateway says occurred)    (What the gateway says it paid)           │
│   [Redpanda/Kafka]                    [Provider CSV: Razorpay, PayU, Cashfree]  │
│          │                                        │                             │
│          ▼ (Spark Structured Streaming)           ▼ (Pandera + PAN Guard)       │
│   ┌────────────────────────────────────────────────────────┐                    │
│   │               APACHE ICEBERG LAKEHOUSE                 │                    │
│   │                 (nessie.db.webhooks)                   │                    │
│   │           PARTITIONED BY bucket(16, tx_id)             │                    │
│   └────────────────────────────────────────────────────────┘                    │
│                              ▲                                                  │
│                              │ (Verification / Demotion Only)                   │
│                   LEG 3: Bank MT940 Statement                                   │
│                   (Proof of cash arriving in bank)                              │
│                                                                                 │
│   GATEWAY: "We charged 1000" ──▶ PROVIDER: "We settled 976.40" ──▶ BANK: "Cash In"│
└─────────────────────────────────────────────────────────────────────────────────┘
</div>

<h3>2.1 Why Two Legs are a Trap: The Need for Bank Evidence</h3>
<p>
Almost every naive reconciliation tutorial matches 2 sources: Gateway Webhooks vs. Settlement CSVs.
</p>
<div class="callout callout-danger">
  <div class="callout-title">The Gateway Bias Trap</div>
  If the payment gateway has a system-wide bug in its reporting pipeline, both the webhook and the settlement CSV might show identical numbers, causing the system to mark the transaction as <code>MATCHED</code>. But what if the money was never actually wired into your ICICI or HDFC corporate bank account?
</div>
<p>
<code>tx-recon</code> introduces an independent <strong>Third Leg</strong>: parsing the raw corporate bank statement (SWIFT MT940 format).
</p>
<ul>
  <li>Leg 1 tells you what was captured.</li>
  <li>Leg 2 tells you what the provider intended to disburse.</li>
  <li>Leg 3 provides cryptographic proof that fiat currency entered the corporate bank account.</li>
</ul>
<p>
<strong>Rule:</strong> The bank leg has <strong>no insert permissions</strong> and <strong>only demotes</strong>. If a transaction matches mathematically between Webhook and Settlement, but cannot be corroborated by an MT940 bank statement deposit, it is demoted to:
<code>EXCEPTION_MISSING_BANK_STATEMENT</code>.
</p>

<h3>2.2 The Complete Status State Machine</h3>
<table>
  <thead>
    <tr>
      <th>Status Name</th>
      <th>Classification</th>
      <th>Meaning / Root Cause</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <td><code>MATCHED</code></td>
      <td>Terminal Success</td>
      <td>Webhook gross matches Settlement net within tolerance ($\\pm 1$ paisa) AND verified by MT940 bank statement.</td>
    </tr>
    <tr>
      <td><code>PENDING_RECONCILIATION</code></td>
      <td>In-Flight</td>
      <td>Freshly ingested streaming webhook awaiting the daily settlement batch.</td>
    </tr>
    <tr>
      <td><code>EXCEPTION_FEE_MISMATCH</code></td>
      <td>Discrepancy</td>
      <td>Settled amount differs from expected amount (Gross $-$ MDR $-$ GST) by more than allowable tolerance.</td>
    </tr>
    <tr>
      <td><code>EXCEPTION_MISSING_WEBHOOK</code></td>
      <td>Orphan Settlement</td>
      <td>The bank settlement file has a transaction for which no webhook was ever received.</td>
    </tr>
    <tr>
      <td><code>EXCEPTION_MISSING_BANK_STATEMENT</code></td>
      <td>Discrepancy</td>
      <td>Matched between webhook and settlement, but bank statement shows no incoming credit wire.</td>
    </tr>
    <tr>
      <td><code>EXCEPTION_CURRENCY_MISMATCH</code></td>
      <td>Quarantine</td>
      <td>Webhook was captured in one currency (e.g., USD) but settlement declared another (e.g., INR).</td>
    </tr>
    <tr>
      <td><code>EXCEPTION_REVERSAL</code></td>
      <td>Special Waiting</td>
      <td>Customer refund, reversal, or chargeback with non-positive amount parked safely awaiting matching debit.</td>
    </tr>
    <tr>
      <td><code>EXCEPTION_LATE_UNRESOLVED</code></td>
      <td>Terminal SLA Failure</td>
      <td>An un-reconciled transaction that exceeded the maximum window (e.g., 7 days) without settling.</td>
    </tr>
    <tr>
      <td><code>EXCEPTION_DUPLICATE_SETTLEMENT</code></td>
      <td>Provider Error</td>
      <td>Byte-identical duplicate line re-sent by the provider.</td>
    </tr>
  </tbody>
</table>

<hr class="page-break">

<!-- ==================== PART 3 ==================== -->
<h2>Part 3: Lakehouse Engineering &amp; Write-Audit-Publish (WAP)</h2>

<h3>3.1 What is WAP (Write-Audit-Publish)?</h3>
<p>
In legacy batch data engineering, a batch job runs an <code>INSERT</code> or <code>UPDATE</code> directly against the production table. If the data is corrupted, or validation fails midway, the production table is left in an inconsistent state, causing incorrect financial dashboards.
</p>
<p>
<strong>Write-Audit-Publish (WAP)</strong> guarantees atomic, fail-closed batch updates using Apache Iceberg branches:
</p>

<div class="diagram-box">
1. WRITE  ──▶ Create Iceberg Branch `ingest/2025-06-10`
               Execute batch MERGE INTO table on the branch only.
               (Production `main` branch remains 100% untouched!)

2. AUDIT  ──▶ Run Batch Health Checks on the branch:
               • Is Batch Drift Zero? (Evaluated rows == sum of status tiles)
               • Is Match Rate &gt;= 95% SLO?
               • Did Residual Scorer complete?

3. PUBLISH ─▶ IF ALL GATES PASS:
                 CALL nessie.system.fast_forward(table, to =&gt; 'ingest/2025-06-10')
                 Rebuild BI Data Mart (`fact_reconciliation`)
                 Drop Branch.
              ELSE:
                 DROP BRANCH! Production `main` NEVER saw the corrupt data!
</div>

<h3>3.2 Apache Iceberg Partition Bucketing</h3>
<p>
Why is the main table partitioned as <code>PARTITIONED BY (bucket(16, transaction_id))</code> instead of <code>PARTITIONED BY (days(timestamp_utc))</code>?
</p>
<ul>
  <li><strong>The Multi-Day Matching Problem:</strong> Webhooks arrive on Day 0. Settlements arrive on Day 2 or 3. If you partition by day, joining settlement rows against target rows requires Spark to scan and shuffle across every single daily partition!</li>
  <li><strong>Join Colocation via Hash Bucketing:</strong> By partitioning both sides into 16 consistent hash buckets by <code>transaction_id</code>, Spark guarantees that incoming transaction <code>tx_123</code> is placed in Bucket 7, and the existing target record for <code>tx_123</code> is also in Bucket 7. This converts an expensive $O(N \\log N)$ full-cluster network shuffle into 16 independent, colocated partition joins!</li>
</ul>

<hr>

<!-- ==================== PART 4 ==================== -->
<h2>Part 4: Exact Financial Math &amp; Rounding Rules</h2>

<h3>4.1 The Integer-Only Rule (Zero Floating Point)</h3>
<p>
In banking software, floating-point types (<code>float</code>, <code>double</code>) are strictly prohibited.
<code>tx-recon</code> represents every monetary figure as <strong>integer paise</strong> (1 Rupee = 100 paise; <code>bigint</code> in SQL, <code>int</code> in Python).
</p>

<h3>4.2 Round-Half-Away-From-Zero</h3>
<p>
Standard division <code>//</code> in Python truncates towards negative infinity (floor). Python's <code>round()</code> function uses round-half-to-even (banker's rounding). In payment reconciliation, the legal standard is <strong>round half away from zero</strong>:
</p>
<pre><code class="language-python">def bps_amount(amount_paise: int, bps: int) -> int:
    if bps == 0:
        return 0
    num = amount_paise * bps
    if num < 0:
        return -((-num + 5000) // 10000)
    return (num + 5000) // 10000
</code></pre>

<p>
To prevent subtle 1-paisa drift between Python unit code and Spark SQL queries, the exact same logic is mirrored into Spark SQL:
</p>
<pre><code class="language-sql">CASE
    WHEN value_col < 0 THEN -(((-(value_col) * bps + 5000) DIV 10000))
    ELSE ((value_col * bps + 5000) DIV 10000)
END
</code></pre>
<p>
The project includes a differential parity test (<a href="../tests/processing/test_fee_sql_parity.py">test_fee_sql_parity.py</a>) that executes both implementations across every instrument, merchant, and date boundary, asserting identical results down to zero difference.
</p>

<hr class="page-break">

<!-- ==================== PART 5 ==================== -->
<h2>Part 5: Streaming Ingestion, Dedup &amp; DLQ Reliability</h2>

<h3>5.1 Confluent Wire Format &amp; Schema Drift</h3>
<p>
When producers send Avro events through Kafka using Schema Registry, Kafka prepends a <strong>5-byte wire framing header</strong>:
</p>
<pre>
┌─────────────────┬───────────────────────────────┬──────────────────────────────────┐
│ Magic Byte: 0x00│ 4-Byte Big-Endian Schema ID   │ Serialized Binary Avro Payload   │
│ (1 byte)        │ (4 bytes, e.g. 0x00 0x00 0x01)│ (N bytes)                        │
└─────────────────┴───────────────────────────────┴──────────────────────────────────┘
</pre>
<p>
<code>ingest_webhooks.py</code> strips the header in Spark SQL:
</p>
<pre><code class="language-python"># Extracts the raw Avro payload after 5 bytes
df.withColumn("fixed_value", expr("substring(value, 6, length(value)-5)"))
# Extracts the Schema ID to verify against Schema Registry
df.withColumn("schema_id", expr("conv(hex(substring(value, 2, 4)), 16, 10)"))
</code></pre>
<div class="callout callout-warning">
  <div class="callout-title">Schema Drift Defense</div>
  If an upstream team updates the webhook payload with a new field (e.g., <code>card_network</code>), the producer's Schema ID changes. If the lakehouse blindly merged without knowing this, new fields would be silently dropped. The engine compares incoming IDs against the registry; if a drift occurs, it raises <code>PermanentIngestError</code> and stops ingestion rather than silently discarding financial data.
</div>

<h3>5.2 The Content-Hashed Dead Letter Queue (DLQ)</h3>
<p>
Undecodable, corrupt, or invalid messages cannot be allowed to crash the stream. They are routed to <code>webhooks_dlq</code>.
</p>
<p>
<strong>The Poison Pill Bug in Naive DLQs:</strong> If a corrupt record has <code>transaction_id = NULL</code>, and the DLQ uses an Iceberg <code>MERGE ... ON t.transaction_id = s.transaction_id</code>, the join fails because <code>NULL = NULL</code> evaluates to <code>UNKNOWN</code>. On every micro-batch replay, the same poison pill is inserted repeatedly, causing unbounded DLQ explosion!
</p>
<p>
<strong>The Solution:</strong> <code>tx-recon</code> computes a deterministic SHA-256 hash across all row fields:
</p>
<pre><code class="language-python">def _dlq_dedupe_hash(cols):
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in cols]
    return F.sha2(F.concat_ws("\x1f", *parts), 256)
</code></pre>
<p>
The DLQ merges on <code>t.payload_hash = s.payload_hash</code>, making poison pills completely idempotent on replays.
</p>

<hr>

<!-- ==================== PART 6 ==================== -->
<h2>Part 6: Security, PCI-DSS &amp; Idempotency</h2>

<h3>6.1 The Pre-Spark PAN Guard (Luhn Check)</h3>
<p>
Under PCI-DSS, storing a customer's Primary Account Number (PAN / 16-digit credit card number) places the entire data lake, S3 buckets, and Spark cluster under strict regulatory audit scope.
</p>
<p>
Before any CSV data is passed to Spark, <code>pan_guard.py</code> scans string columns:
</p>
<ol>
  <li><strong>Issuer Prefix Check (IIN):</strong> Checks if the number starts with Visa (4), Mastercard (51-55, 22-27), Amex (34, 37), RuPay (60, 65, 81-89). This prevents phone numbers or bank reference IDs from triggering false alarms.</li>
  <li><strong>Luhn Checksum Verification:</strong> Doubles every second digit from right to left; if the sum modulo 10 is 0, it is a genuine card number.</li>
  <li><strong>Fail-Closed Action:</strong> If a card number is detected, the batch is instantly terminated and quarantined.</li>
</ol>

<h3>6.2 Split Settlements vs. Redeliveries</h3>
<p>
In real payment flows, a transaction might appear twice in settlement files:
</p>
<ul>
  <li><strong>Case A (Redelivery):</strong> The gateway sent the exact same row twice (same amount, same date, same UTR).</li>
  <li><strong>Case B (Partial Instalment):</strong> A merchant was disbursed Rs. 1,000 in two parts: Rs. 400 on Monday, and Rs. 600 on Tuesday.</li>
</ul>
<p>
Naive reconciliation groups by <code>transaction_id</code> and takes <code>row_number() == 1</code>, which silently drops the second instalment! <code>reconcile.py: fold_settlements</code> first groups identical redeliveries and dedups them, then <strong>sums legitimate multi-part instalments</strong> per transaction, stamping the final completion date.
</p>

<hr class="page-break">

<!-- ==================== PART 7 ==================== -->
<h2>Part 7: Codebase Architecture Map</h2>

<table>
  <thead>
    <tr>
      <th>Module Path</th>
      <th>Key Classes / Functions</th>
      <th>Operational Role</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <td><code>src/common/settings.py</code></td>
      <td><code>Settings</code>, <code>get_settings()</code></td>
      <td>Pydantic configuration management. Handles secret resolution (<code>*_FILE</code> pattern) and local vs. Docker profiles.</td>
    </tr>
    <tr>
      <td><code>src/common/config.py</code></td>
      <td><code>get_spark_session()</code></td>
      <td>Builds SparkSession with Nessie Catalog, Iceberg SQL extensions, S3A/MinIO credentials, and AQE settings.</td>
    </tr>
    <tr>
      <td><code>src/common/schemas.py</code></td>
      <td><code>WEBHOOK_AVRO_SCHEMA</code>, Statuses</td>
      <td>Single source of truth for schema definitions, status enums, and terminal state classifications.</td>
    </tr>
    <tr>
      <td><code>src/validation/pan_guard.py</code></td>
      <td><code>scan_frame()</code>, <code>find_pans()</code></td>
      <td>Scans DataFrames for card numbers using IIN prefix regex + Luhn checksum. Blocks PCI breaches.</td>
    </tr>
    <tr>
      <td><code>src/validation/file_registry.py</code></td>
      <td><code>record_file()</code>, <code>file_hash()</code></td>
      <td>SHA-256 file deduplication registry. Prevents redundant reprocessing of previously ingested drops.</td>
    </tr>
    <tr>
      <td><code>src/validation/validate_settlement.py</code></td>
      <td><code>validate_latest_settlement()</code></td>
      <td>Pandera schema validation, quarantine generation, and volume anomaly detection.</td>
    </tr>
    <tr>
      <td><code>src/adapters/settlement.py</code></td>
      <td><code>RazorpayAdapter</code>, <code>PayUAdapter</code>...</td>
      <td>Normalizes provider-specific CSV schemas (dates, currencies, instruments, fees) into canonical layout.</td>
    </tr>
    <tr>
      <td><code>src/adapters/bank_statement.py</code></td>
      <td><code>parse_mt940()</code></td>
      <td>Parses SWIFT MT940 statement files using <code>mt-940</code> package into structured bank credit records.</td>
    </tr>
    <tr>
      <td><code>src/ingestion/ingest_webhooks.py</code></td>
      <td><code>run_ingestion()</code>, <code>_write_batch()</code></td>
      <td>Continuous Spark Structured Streaming from Kafka/Redpanda to Iceberg with dedup and DLQ routing.</td>
    </tr>
    <tr>
      <td><code>src/processing/fee_engine.py</code></td>
      <td><code>FeeEngine</code>, <code>compute_fee()</code></td>
      <td>Evaluates versioned rate cards, instrument rates, and per-merchant negotiated fees in integer paise.</td>
    </tr>
    <tr>
      <td><code>src/processing/reconcile.py</code></td>
      <td><code>run_reconciliation()</code></td>
      <td>Generates dynamic SQL <code>MERGE INTO</code>, combines split instalments, runs bank corroboration leg, and cleans temp views.</td>
    </tr>
    <tr>
      <td><code>src/processing/residual.py</code></td>
      <td><code>apply_residual()</code>, <code>score_match()</code></td>
      <td>Sigmoid-based second-opinion score that monotonically demotes questionable matches to exceptions.</td>
    </tr>
    <tr>
      <td><code>src/processing/wap.py</code></td>
      <td><code>create_branch()</code>, <code>publish_branch()</code></td>
      <td>Manages Iceberg Write-Audit-Publish branches, isolating unverified writes from production <code>main</code>.</td>
    </tr>
    <tr>
      <td><code>src/pipeline.py</code></td>
      <td><code>run_daily()</code></td>
      <td>End-to-end 5-step daily batch orchestrator coordinating validation, WAP branch MERGE, gates, and mart refresh.</td>
    </tr>
    <tr>
      <td><code>dags/reconciliation_dag.py</code></td>
      <td><code>daily_tx_reconciliation</code></td>
      <td>Airflow DAG running daily with SLA callbacks, retries, and task dependencies.</td>
    </tr>
    <tr>
      <td><code>scripts/replay_dlq.py</code></td>
      <td><code>main()</code></td>
      <td>Maker-checker DLQ replay tool requiring reason and approver parameters.</td>
    </tr>
  </tbody>
</table>

<hr class="page-break">

<!-- ==================== PART 8 ==================== -->
<h2>Part 8: Comprehensive Interview Q&amp;A Bank (30+ High-Yield Questions)</h2>

<h3>Track 1: Beginner &amp; Financial Domain Fundamentals</h3>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge">Q1 · Domain</span>
    What is transaction reconciliation, and why can't a business just trust their payment gateway's dashboard?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> Reconciliation is the accounting process of proving that internal transaction records (orders placed by customers) match the payment gateway's collection logs and the company's real bank statement balance.<br>
    A company cannot simply trust the gateway's dashboard because:
    <ul>
      <li><strong>Fee Drift &amp; Overcharging:</strong> Gateways process millions of transactions and may misapply negotiated rate cards (e.g., charging 2.0% standard instead of 1.8% contracted). Without independent math, overcharges go unnoticed.</li>
      <li><strong>Settlement Timing Cutoffs:</strong> Money authorized on day 0 may be settled across multiple days or delayed by banking rails.</li>
      <li><strong>Technical Drops:</strong> Webhooks can drop due to network timeouts; a customer might be debited, but your backend never registered the order.</li>
      <li><strong>Audit &amp; Legal Compliance:</strong> Auditors and tax authorities (GST in India) require external, independent proof that money recorded as revenue was genuinely settled into the corporate treasury.</li>
    </ul>
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge">Q2 · Domain</span>
    What is MDR, how does GST apply to it, and what is the exact formula for net settlement?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong>
    <ul>
      <li><strong>MDR (Merchant Discount Rate):</strong> The processing commission deducted by the gateway/acquirer, typically quoted in basis points (1 bps = 0.01%). For example, 200 bps = 2.0%.</li>
      <li><strong>GST on MDR:</strong> Under Indian tax regulations, an 18% Goods &amp; Services Tax applies to the MDR fee (not the gross payment).</li>
    </ul>
    <strong>Formulas:</strong>
    $$\text{MDR Fee} = \\lfloor \frac{\text{Gross Amount} \times \text{MDR bps} + 5000}{10000} \rfloor$$
    $$\text{GST} = \\lfloor \frac{\text{MDR Fee} \times 1800 + 5000}{10000} \rfloor$$
    $$\text{Net Settled Amount} = \text{Gross Amount} - \text{MDR Fee} - \text{GST}$$
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge">Q3 · Math</span>
    Why are all monetary amounts stored as integer paise rather than standard floating-point numbers?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> Floating-point numbers (IEEE-754) represent numbers in binary base-2, which cannot precisely represent fractional decimal values such as 0.1 or 0.01. This causes rounding noise (e.g., <code>0.1 + 0.2 = 0.30000000000000004</code>). In financial systems processing 10M transactions, fractional rounding errors accumulate into significant discrepancies. By representing currency in minor units (integer paise: 1 Rupee = 100 paise; <code>bigint</code> in SQL), all additions, subtractions, and rounded multiplications are 100% deterministic, exact, and discrete.
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge">Q4 · Architecture</span>
    What is the "Three-Legged Reconciliation" model, and why is matching webhooks to settlements insufficient?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> Two-legged reconciliation only matches Gateway Webhooks against Provider Settlement CSVs. Both of these files are generated by the <em>same</em> entity (the gateway). If the gateway has a platform outage or ledger corruption, its settlement file may mathematically match its webhook file while the fiat money was never actually transferred to the company's bank.<br>
    The <strong>Third Leg</strong> incorporates SWIFT MT940 bank statements directly from the company's corporate bank. If a transaction is mathematically matched between webhook and settlement, but no corresponding cash deposit exists in the bank statement within the allowed lag window, it is demoted to <code>EXCEPTION_MISSING_BANK_STATEMENT</code>.
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge">Q5 · Domain</span>
    What is a basis point (bps), and why do financial engineers use it instead of percentages?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> One basis point ($1\text{ bps}$) is one-hundredth of a percentage point: $1\text{ bps} = 0.01\\% = 0.0001$. Financial engineers use basis points because fee adjustments often involve fractional percentages (e.g., negotiating from $1.85\\%$ down to $1.80\\%$). Speaking in "basis points" (185 bps vs. 180 bps) eliminates verbal ambiguity (e.g., "rate went down by 5 basis points" vs. confusing relative percentage drops) and allows rate cards to be represented as pure integers in configurations.
  </div>
</div>

<hr class="page-break">

<h3>Track 2: Data Engineering &amp; Lakehouse Architecture</h3>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge qa-badge-adv">Q6 · Lakehouse</span>
    What is the Write-Audit-Publish (WAP) pattern, and how does Apache Iceberg branching implement it?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> WAP ensures that unverified or corrupt data is never written directly to the production branch where downstream consumers or BI tools can read it:
    <ol>
      <li><strong>Write:</strong> The daily batch writes updates to an isolated, short-lived Iceberg branch (e.g., <code>ingest/2025-06-10</code>) using <code>spark.wap.branch</code>.</li>
      <li><strong>Audit:</strong> Automated data quality gates execute on the branch: asserting batch drift is zero, verifying match-rate SLO ($\\ge 95\\%$), and running the residual check.</li>
      <li><strong>Publish:</strong> If all gates pass, Iceberg executes a fast-forward merge (<code>CALL catalog.system.fast_forward(...)</code>), atomically moving <code>main</code> to point to the new snapshot. If any gate fails, the branch is dropped and production <code>main</code> remains completely untouched.</li>
    </ol>
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge qa-badge-adv">Q7 · Lakehouse</span>
    Why is the table partitioned by <code>bucket(16, transaction_id)</code> instead of by day or month?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> If a table is partitioned by transaction date (e.g., <code>days(timestamp_utc)</code>), a settlement batch arriving on Day 3 needs to find webhook rows from Day 0, Day 1, or Day 2. Spark would have to perform a massive shuffle across multiple day partitions to complete the join.<br>
    Iceberg's <code>bucket(16, transaction_id)</code> hashes the join key into 16 discrete buckets. The batch data is repartitioned into the same 16 buckets before the <code>MERGE INTO</code>. Because both datasets agree on the partition count and hash algorithm, Spark colocates the data: Bucket 4 on the source only joins with Bucket 4 on the target, completely eliminating full-table cross-node shuffles during merges.
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge qa-badge-adv">Q8 · Lakehouse</span>
    What is the difference between Copy-on-Write (CoW) and Merge-on-Read (MoR) in Iceberg, and which does this system use?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong>
    <ul>
      <li><strong>Copy-on-Write (CoW):</strong> When a row is updated, the entire Parquet data file containing that row must be rewritten with the updated values. This results in heavy write amplification during frequent updates.</li>
      <li><strong>Merge-on-Read (MoR):</strong> Updates and deletes are written to lightweight positional or equality delete files. The reading engine merges the delete files with base files at query time.</li>
    </ul>
    <code>tx-recon</code> configures <code>'write.merge.mode' = 'merge-on-read'</code>, <code>'write.update.mode' = 'merge-on-read'</code>, and <code>'write.delete.mode' = 'merge-on-read'</code>. This allows streaming webhooks and daily settlement merges to complete with low write latency without rewriting 128 MB Parquet files on every batch.
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge qa-badge-adv">Q9 · Lakehouse</span>
    What routine maintenance operations are required for an Iceberg table running Merge-on-Read, and why?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> Because Merge-on-Read creates delete files and metadata manifests over time, query performance can degrade without table maintenance. <code>reconcile.py: maintain_tables</code> runs four operations in sequence:
    <ol>
      <li><code>expire_snapshots(retain_last => 7)</code>: Drops older metadata snapshots while retaining roughly a week of time-travel capability.</li>
      <li><code>remove_orphan_files(older_than => 3 days)</code>: Deletes unreferenced files from abandoned WAP branches or crashed tasks.</li>
      <li><code>rewrite_data_files(strategy => 'binpack')</code>: Compacts small data and delete files into optimized 128 MB Parquet files, resolving MoR read overhead.</li>
      <li><code>rewrite_manifests()</code>: Optimizes manifest lists for fast query partition pruning.</li>
    </ol>
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge qa-badge-adv">Q10 · Architecture</span>
    How are Trino and Metabase connected to the Iceberg Lakehouse?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> Project Nessie acts as the Iceberg REST catalog. Trino is configured with an Iceberg catalog connector (<code>trino/catalog/nessie.properties</code>) pointing to Nessie's REST API and MinIO (S3-compatible storage). Metabase connects to Trino via Starburst/Trino JDBC. When <code>refresh_mart</code> rebuilds <code>fact_reconciliation</code> on <code>main</code>, Trino immediately serves the latest analytical queries to Metabase dashboards without moving data to an external warehouse.
  </div>
</div>

<hr class="page-break">

<h3>Track 3: Real-Time Streaming &amp; Kafka Ingestion</h3>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge">Q11 · Streaming</span>
    What is the Confluent wire format, and why does <code>_decode_guard</code> slice off the first 5 bytes?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> Confluent Schema Registry prepends a 5-byte header to every Kafka message payload:
    <ul>
      <li>Byte 0: Magic byte (always <code>0x00</code>).</li>
      <li>Bytes 1–4: 4-byte big-endian integer representing the Schema ID in the Schema Registry.</li>
      <li>Bytes 5+: The actual serialized binary Avro data.</li>
    </ul>
    A standard Avro decoder (like Spark's <code>from_avro</code>) fails if handed the 5-byte header because it expects raw Avro magic headers. <code>_decode_guard</code> verifies Byte 0 is <code>0x00</code>, extracts the Schema ID from bytes 1–4, and extracts <code>substring(value, 6)</code> to pass clean Avro bytes to <code>from_avro</code>.
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge">Q12 · Streaming</span>
    How does the streaming engine detect schema drift, and why does it fail closed?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> During stream startup, <code>_registry_schema_id</code> queries the Schema Registry for the latest schema ID registered under <code>gateway_webhooks-value</code>. In each micro-batch, Spark extracts the distinct <code>schema_id</code>s present in the records. If any record carries a schema ID that differs from the expected ID, the pipeline raises <code>PermanentIngestError</code> and halts.<br>
    <strong>Why fail-closed?</strong> If a producer introduces a new field (e.g. <code>card_network</code>) under a new schema version, Spark's pinned Avro schema would ignore it, and Iceberg's explicit named column <code>MERGE INTO</code> would silently drop the column. Halting the stream forces engineers to update schemas and table DDL without losing data.
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge">Q13 · Streaming</span>
    How does watermarking work in <code>ingest_webhooks.py</code>, and why is it necessary?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> The streaming pipeline runs stateful deduplication (<code>dropDuplicates(["transaction_id"])</code>). To deduplicate across streaming micro-batches, Spark must maintain a state store of seen transaction IDs. Without a watermark, Spark would retain every transaction ID forever, causing unbounded memory growth and JVM OutOfMemoryErrors.<br>
    The watermark (<code>withWatermark("event_time", "1 day")</code>) instructs Spark that events arriving more than 1 day late relative to the maximum observed event time can be dropped, allowing Spark to safely evict older IDs from state memory.
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge">Q14 · Streaming</span>
    Why does the streaming ingestion use <code>foreachBatch</code> instead of a standard streaming sink?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> Standard Spark streaming sinks (like <code>df.writeStream.toTable(...)</code>) only support append-only or simple complete-mode updates. The webhook ingestion path requires advanced branching logic:
    <ol>
      <li>Splitting valid events from malformed rows.</li>
      <li>Upserting valid events via an Iceberg <code>MERGE INTO</code> (inserting new records or healing existing <code>MISSING_WEBHOOK</code> placeholders when late webhooks arrive).</li>
      <li>Routing malformed rows to an independent DLQ Iceberg table.</li>
      <li>Detecting late-arriving events and calculating schema drift metrics.</li>
    </ol>
    <code>foreachBatch</code> allows executing custom multi-table SQL MERGE transactions on each micro-batch DataFrame.
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge">Q15 · Streaming</span>
    What happens if an already reconciled transaction is redelivered via webhook with a different amount?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> In <code>ingest_webhooks.py</code>, the <code>MERGE INTO</code> statement contains a specialized second <code>WHEN MATCHED</code> clause:
    <pre><code class="language-sql">WHEN MATCHED AND (t.reconciliation_status IN ('EXCEPTION_MISSING_WEBHOOK', ...)) THEN
    UPDATE SET ... -- heals placeholder
WHEN MATCHED THEN UPDATE SET
    t.duplicate_mutation_count = COALESCE(t.duplicate_mutation_count, 0) + 1,
    t.last_duplicate_at = current_timestamp()
</code></pre>
    If a transaction was already terminal (e.g., <code>MATCHED</code>), the streaming merge does <strong>not</strong> overwrite the settled amount. Instead, it increments <code>duplicate_mutation_count</code> and updates the timestamp, generating a visible audit trail that the gateway attempted to mutate an already-closed ledger transaction.
  </div>
</div>

<hr class="page-break">

<h3>Track 4: Edge Cases, Security &amp; Financial Traps</h3>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge qa-badge-edge">Q16 · Edge Cases</span>
    How did poison pills in the Dead Letter Queue duplicate endlessly on replay, and how did content-based hashing solve this?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> When corrupt rows lacked a <code>transaction_id</code> (i.e. <code>transaction_id IS NULL</code>), a standard Iceberg <code>MERGE INTO dlq t USING batch s ON t.transaction_id = s.transaction_id</code> failed to match because in SQL 3-valued logic, <code>NULL = NULL</code> evaluates to <code>UNKNOWN</code>. Consequently, every replay of the batch evaluated <code>WHEN NOT MATCHED</code> and inserted duplicate rows into the DLQ.<br>
    The solution was introducing <code>payload_hash</code>:
    $$\text{payload\\_hash} = \text{SHA256}(\text{col}_1 \\parallel \text{0x1F} \\parallel \text{col}_2 \\parallel \\dots)$$
    Merging on <code>ON t.payload_hash = s.payload_hash</code> guarantees that poison records without IDs match their existing hash, ensuring strictly idempotent single-row DLQ entries.
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge qa-badge-edge">Q17 · Edge Cases</span>
    How does the system distinguish between a payment provider redelivery and a multi-part split instalment?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> In <code>reconcile.py: fold_settlements</code>:
    <ul>
      <li><strong>Redeliveries:</strong> Rows that share the same <code>transaction_id</code>, <code>settled_amount_paise</code>, <code>settlement_date</code>, and <code>bank_ref_id</code> are identical deliveries. A Spark window function <code>row_number() over (partition by ...)</code> collapses them to 1 row.</li>
      <li><strong>Split Instalments:</strong> Rows with the same <code>transaction_id</code> but different amounts or dates represent partial settlements. These are <strong>summed</strong> (<code>F.sum("settled_amount_paise")</code>), preserving the latest date as the completion date. This prevents partial payments from being falsely quarantined as duplicates.</li>
    </ul>
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge qa-badge-edge">Q18 · Edge Cases</span>
    How are negative payment events (refunds, chargebacks, reversals) handled without corrupting the reconciliation math?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> Gateway webhooks indicating refunds or chargebacks carry negative amounts ($\\le 0$) and statuses like <code>REFUND</code> or <code>CHARGEBACK</code>. Previously, naive validation filtered on <code>amount_paise > 0</code>, dumping them into the DLQ alongside corrupt data.<br>
    <code>tx-recon</code> parses them via <code>_reversal_condition()</code> and parks them in the main table with <code>EXCEPTION_REVERSAL</code>. Because the settlement schema currently quarantines negative amounts, these rows wait safely in the ledger until a matching debit entry arrives, making them visible rather than lost in a DLQ.
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge qa-badge-edge">Q19 · Security</span>
    Explain how the PAN Guard works, why it uses the Luhn algorithm, and why it runs before Spark.
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> Under PCI-DSS, ingesting a 16-digit credit card number (PAN) puts the entire data lake, Spark infrastructure, and object storage into strict regulatory compliance scope.<br>
    <code>pan_guard.py</code> executes before Spark reads the CSV files:
    <ol>
      <li>It scans string columns using regex matching Major Industry Identifier (IIN) prefixes: Visa (4), Mastercard (51-55, 22-27), Amex (34, 37), RuPay (60, 65, 81-89).</li>
      <li>For each candidate, it executes the Luhn algorithm (doubling alternate digits and checking modulo 10).</li>
      <li>If a Luhn-valid card number is detected, it raises <code>SettlementValidationError</code> and terminates the pipeline immediately.</li>
    </ol>
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge qa-badge-edge">Q20 · ML/Math</span>
    What is the Residual Scorer, what formula does it use, and why must it be strictly monotonic (downgrade-only)?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> After the rule-based MERGE, <code>residual.py</code> scores matches using a sigmoid function applied to fee variances:
    $$S(x) = \frac{1}{1 + e^{-x}}$$
    It compares the settled amount against both standard instrument rates and merchant-negotiated rates. If a transaction matches standard rates but violates merchant-negotiated terms, or exhibits anomalous variance, the score exceeds threshold $\tau = 0.90$.<br>
    <strong>Monotonicity:</strong> The residual pass <strong>only ever demotes</strong> (<code>MATCHED $\to$ EXCEPTION_FEE_MISMATCH</code>). It can <em>never</em> promote an exception back to <code>MATCHED</code>. This mathematical guarantee ensures that false positives are monotonically non-increasing.
  </div>
</div>

<hr class="page-break">

<h3>Track 5: System Design, Testing &amp; Production Operations</h3>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge qa-badge-adv">Q21 · Testing</span>
    How do you test a complex financial reconciliation engine without circular test logic?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> Circular test logic occurs when test assertions score code against outputs generated by the same code's helper functions (e.g. using <code>FeeEngine.compute_fee()</code> to generate test fixtures).<br>
    In <code>tx-recon</code>, <a href="../tests/fixtures/recon_cases.yaml">tests/fixtures/recon_cases.yaml</a> contains <strong>41 ground-truth test cases worked out entirely by hand</strong> from contractual rate cards and legal arithmetic definitions. The tests compare Spark's decision query against these hand-calculated expectations, ensuring independent verification.
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge qa-badge-adv">Q22 · Testing</span>
    What is mutation testing, and why did this project implement <code>scripts/mutation_score.py</code>?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> 100% line coverage does not prove tests are effective; tests might execute lines without asserting outputs. Mutation testing (via <code>mutmut</code>) introduces intentional bugs ("mutants") into the source code—such as changing <code>+</code> to <code>-</code>, replacing <code>>=</code> with <code>></code>, or modifying basis points. The test suite is executed against each mutant. If the tests fail, the mutant is "killed"; if tests pass, the mutant "survived" (a test blind spot). <code>mutation_score.py</code> enforces an 80%+ mutation kill score as a CI gate.
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge qa-badge-adv">Q23 · Architecture</span>
    What is the maker-checker pattern, and where is it enforced in this codebase?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> The maker-checker (or four-eyes) principle is a financial governance rule stating that any manual action affecting money must involve at least two people: one to initiate (maker) and one to verify/authorize (checker).<br>
    In <code>scripts/replay_dlq.py</code>, purging rows from the DLQ (<code>--delete</code>) strictly requires both <code>--reason &lt;TICKET&gt;</code> and <code>--approved-by &lt;NAME&gt;</code>, validated before any write occurs. The purge is recorded in an append-only JSONL log (<code>data/corrections.jsonl</code>) via <code>journal_correction</code> after the replay and purge succeed.
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge qa-badge-adv">Q24 · System Design</span>
    If daily payment volume scales from 1M to 100M transactions per day, how would you evolve this architecture?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong>
    <ol>
      <li><strong>Compute Scaling:</strong> Transition PySpark from <code>local[*]</code> to Amazon EMR or Spark-on-K8s with dynamic executor allocation.</li>
      <li><strong>Partition Tuning:</strong> Increase bucket count from <code>bucket(16, transaction_id)</code> to <code>bucket(256, transaction_id)</code> or <code>bucket(512, transaction_id)</code> to keep each bucket file size around 128 MB.</li>
      <li><strong>Validation Engine:</strong> The current Pandas validation processes ~1.2M rows/sec. The project already implements a Polars validator (<a href="../src/validation/settlement_schema_pl.py">settlement_schema_pl.py</a>) capable of <strong>7.07M rows/sec</strong>, which can validate 100M rows in under 15 seconds.</li>
      <li><strong>Kafka Partitions:</strong> Expand Kafka/Redpanda topic from 16 to 64 partitions to scale consumer concurrency.</li>
      <li><strong>Object Storage:</strong> Transition from MinIO to Amazon S3 with Glue Data Catalog, leveraging S3 multi-prefix request distribution.</li>
    </ol>
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge qa-badge-adv">Q25 · System Design</span>
    Walk me through a full day in the life of a transaction: from user clicking "Pay" to the CFO viewing Metabase.
  </div>
  <div class="qa-a">
    <strong>Answer:</strong>
    <ol>
      <li><strong>Capture:</strong> Customer completes payment. Gateway generates webhook with timestamp and payload.</li>
      <li><strong>Streaming Ingestion:</strong> Kafka receives Avro message. Spark streaming strips wire framing, checks schema registry, deduplicates over watermark, and merges into Iceberg <code>webhooks</code> table with status <code>PENDING_RECONCILIATION</code>.</li>
      <li><strong>Settlement Drop:</strong> Gateway drops daily settlement CSV. MT940 bank statement arrives from bank.</li>
      <li><strong>Audit &amp; Validation:</strong> Airflow triggers daily DAG. File registry hashes CSV for idempotency. PAN guard verifies no raw card numbers exist. Pandera normalizes currency and instruments to canonical format.</li>
      <li><strong>WAP Branch MERGE:</strong> Spark creates Iceberg branch <code>ingest/YYYY-MM-DD</code>. <code>fold_settlements</code> combines partial instalments. The 5-clause MERGE joins settlement against webhook, applying versioned rate card logic.</li>
      <li><strong>Bank Third Leg &amp; Residuals:</strong> MT940 lines corroborate incoming cash; uncorroborated rows demote to <code>EXCEPTION_MISSING_BANK_STATEMENT</code>. Residual scorer demotes suspicious matches.</li>
      <li><strong>Publish:</strong> Drift check ($0$ drift) and SLO gate ($\\ge 95\\%$) pass. Branch fast-forwards to <code>main</code>. <code>fact_reconciliation</code> mart refreshes.</li>
      <li><strong>Analytics:</strong> Trino queries the updated Iceberg mart; Metabase displays fresh match-rate KPIs and fee mismatch alerts on the CFO dashboard.</li>
    </ol>
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge qa-badge-adv">Q26 · SQL</span>
    Explain the 4 <code>UPDATE</code> arms and 1 <code>INSERT</code> arm of the batch <code>MERGE INTO</code> query in <code>reconcile.py</code>.
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> The batch MERGE in <code>reconcile.py</code> follows a deterministic priority order:
    <ol>
      <li><strong>Arm 1 (Placeholder Preserve):</strong> <code>WHEN MATCHED AND (t.status IN ('EXCEPTION_MISSING_WEBHOOK', 'EXCEPTION_LATE_UNRESOLVED')) THEN UPDATE bank_ref_id, instrument_type</code>. Preserves existing placeholder status on re-runs; avoids re-demoting late unresolved rows.</li>
      <li><strong>Arm 2 (Null Amount):</strong> <code>WHEN MATCHED AND t.amount_paise IS NULL THEN UPDATE status = 'EXCEPTION_FEE_MISMATCH'</code>.</li>
      <li><strong>Arm 3 (Currency Mismatch):</strong> <code>WHEN MATCHED AND t.currency &lt;&gt; s.currency THEN UPDATE status = 'EXCEPTION_CURRENCY_MISMATCH'</code>. Prevents cross-currency math.</li>
      <li><strong>Arm 4 (Tolerance / Normal Match):</strong> <code>WHEN MATCHED AND t.status NOT IN TERMINAL THEN UPDATE status = CASE WHEN ABS(...) &lt;= tol THEN 'MATCHED' ELSE 'EXCEPTION_FEE_MISMATCH' END</code>. Evaluates fee + GST math against rate card tolerance.</li>
      <li><strong>Arm 5 (When Not Matched):</strong> <code>WHEN NOT MATCHED THEN INSERT (...) VALUES (..., 'EXCEPTION_MISSING_WEBHOOK')</code>. Creates an orphan placeholder row when settlement arrives without a webhook.</li>
    </ol>
    There is no <code>DELETE</code> arm: financial records are immutable.
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge qa-badge-adv">Q27 · Operational</span>
    What is the difference between <code>lag_days</code> and <code>late_sla_days</code> in batch processing?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong>
    <ul>
      <li><code>lag_days</code> (Per-Provider): The permissible expected delay between webhook authorization and settlement payout (e.g. 1 day for Cashfree, 2 days for Razorpay, 3 days for PayU). Used to determine whether a missing webhook is genuinely missing or merely in-flight within normal banking lag (<code>missing_within_lag</code>).</li>
      <li><code>late_sla_days</code> (Global Policy): The hard upper ceiling (default 7 days). Any unresolved transaction remaining un-reconciled after 7 days is automatically aged to <code>EXCEPTION_LATE_UNRESOLVED</code> by the late-SLA sweep, ensuring unresolved liabilities are visible to finance.</li>
    </ul>
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge qa-badge-adv">Q28 · Observability</span>
    How does the pipeline detect settlement volume anomalies?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> In <code>validate_settlement.py: _warn_volume_shift</code>, the validator inspects prior curated settlement files in the data directory:
    <ul>
      <li>If today's file row count is <strong>&lt; 50%</strong> of the previous drop, it flags a potential partial/interrupted file drop.</li>
      <li>If today's file row count is <strong>&gt; 200%</strong> of the previous drop, it flags an unexpected volume surge.</li>
    </ul>
    When <code>strict_slo=True</code>, volume anomalies trigger a <code>SettlementValidationError</code>, preventing an incomplete or duplicate batch from being merged into the lakehouse.
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge qa-badge-adv">Q29 · Engineering</span>
    Why did <code>to_timestamp</code> without an explicit format pattern perform better on gateway timestamps than an explicit RFC-3339 pattern?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong> Gateways send timestamps with subtle formatting variations across providers: <code>2026-06-10T14:30:05Z</code>, <code>2026-06-10 14:30:05</code>, 4-decimal fractions (<code>.1234</code>), 6-decimal fractions (<code>.123456</code>), and date-only strings. Empirical testing against Spark 3.5 showed that passing an explicit pattern (<code>yyyy-MM-dd'T'HH:mm:ss[.SSS][XXX]</code>) accepted only 9 out of 17 real gateway variations, while <code>to_timestamp()</code> without an explicit pattern accepted 14 out of 17 variations without failing. Slicing unconstrained strings with strict patterns turned valid timestamps into <code>NULL</code>s, which would artificially lower late-unresolved counts and distort match-rate metrics.
  </div>
</div>

<div class="qa-card">
  <div class="qa-q">
    <span class="qa-badge qa-badge-adv">Q30 · Forensic Audit</span>
    If an auditor asks for proof of why a Rs. 10,000 transaction was marked <code>EXCEPTION_FEE_MISMATCH</code>, how can you prove it from this architecture?
  </div>
  <div class="qa-a">
    <strong>Answer:</strong>
    <ol>
      <li>Query the Iceberg table at the exact snapshot or using time travel: <code>SELECT * FROM nessie.db.webhooks VERSION AS OF &lt;snapshot_id&gt; WHERE transaction_id = 'tx_123'</code>.</li>
      <li>Retrieve the exact gross amount (1,000,000 paise), instrument type (CREDIT_CARD), merchant ID, and settlement date.</li>
      <li>Retrieve the rate card in effect for that date from <code>config/fee_rates.yaml</code> (e.g., v2.0.0: 200 bps MDR + 18% GST).</li>
      <li>Demonstrate the hand calculation: Fee = 20,000 paise, GST = 3,600 paise $\to$ Expected Net = 976,400 paise.</li>
      <li>Show the curated settlement CSV entry: Settled Amount = 970,000 paise. Difference = 6,400 paise ($&gt; \\pm 1$ paisa tolerance).</li>
      <li>Show that the Iceberg snapshot and audit log confirm no manual alteration occurred without a maker-checker record in <code>corrections.jsonl</code>.</li>
    </ol>
  </div>
</div>

</body>
</html>
"""


def generate_pdf():
    project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    tmp_html = os.path.join(project_root, "tmp", "guide.html")
    output_pdf = os.path.join(project_root, "Transaction_Reconciliation_Complete_Guide.pdf")
    docs_pdf = os.path.join(project_root, "docs", "Transaction_Reconciliation_Complete_Guide.pdf")
    temp_pdf = os.path.join(os.environ.get("TEMP", "/tmp"), "tx_guide.pdf")  # noqa: S108 - env-overridable scratch path

    os.makedirs(os.path.dirname(tmp_html), exist_ok=True)
    with open(tmp_html, "w", encoding="utf-8") as f:
        f.write(HTML_TEMPLATE)

    print(f"Wrote HTML template to {tmp_html}")

    chrome_exe = r"C:\Program Files\Google\Chrome\Application\chrome.exe"
    edge_exe = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
    browser_exe = chrome_exe if os.path.exists(chrome_exe) else edge_exe

    if not os.path.exists(browser_exe):
        raise RuntimeError("Neither Chrome nor Edge executable found!")

    print(f"Rendering PDF with {browser_exe}...")

    # Delete any stale render first: a failed headless run must not be
    # mistaken for success because an old tx_guide.pdf is still on disk.
    with suppress(FileNotFoundError):
        os.unlink(temp_pdf)

    # Encode file URL properly to avoid spaces breaking headless arguments
    from urllib.request import pathname2url

    file_url = "file:///" + pathname2url(tmp_html).replace("\\", "/")

    cmd = [
        browser_exe,
        "--headless",
        "--no-sandbox",
        "--disable-gpu",
        "--no-pdf-header-footer",
        f"--print-to-pdf={temp_pdf}",
        file_url,
    ]
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=120)  # noqa: S603 - fixed browser path, argv list, no shell
    except subprocess.TimeoutExpired:
        print("ERROR: PDF render timed out after 120s")
        sys.exit(1)

    import shutil

    if res.returncode == 0 and os.path.exists(temp_pdf) and os.path.getsize(temp_pdf) > 0:
        shutil.copyfile(temp_pdf, output_pdf)
        shutil.copyfile(temp_pdf, docs_pdf)
        size_kb = os.path.getsize(output_pdf) / 1024
        print(f"SUCCESS: Generated {output_pdf} ({size_kb:.1f} KB)")
        print(f"SUCCESS: Copied to {docs_pdf}")
    else:
        print("ERROR: Failed to generate PDF!")
        print("STDOUT:", res.stdout)
        print("STDERR:", res.stderr)
        sys.exit(1)


if __name__ == "__main__":
    generate_pdf()
