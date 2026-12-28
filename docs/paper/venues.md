# Paper venues: verification notes

Access date for every entry below: **2026-12-10**. Each entry was checked
by fetching the primary page named in the entry (conference, society,
publisher, arXiv, or Crossref publisher metadata). Anything not confirmed
on a primary page is in the Unverified list at the end. No fees,
deadlines, or dates are stated without a fetched source.

## Summary

| Candidate | Verified on primary page | Topical fit for tx-recon benchmark | Author fee status at access date |
| :--- | :--- | :--- | :--- |
| arXiv (cs.DB; cs.LG / stat.ML cross-list) | Category taxonomy, live listings, endorsement and submission-guideline pages | Immediate preprint route; cs.DB is the natural primary category | Submission is free for authors (arXiv submission guidelines) |
| SIGMOD/PODS workshops (incl. DaMoN, FinDS listings) | 2026 site and affiliated-workshops page; 2027 site and workshop call | Strong parent venue; FinDS is the closest topical match found | ACM open-access model from 2026; 2026 subsidised APC amounts stated on SIGMOD 2026 site. 2027 amounts unverified |
| DaMoN (at SIGMOD) | DaMoN 2026 site: 22nd edition, held with SIGMOD/PODS 2026 | Partial: hardware performance and benchmarks, not reconciliation per se | Publishes in ACM Digital Library per its call; ACM model applies. DaMoN-specific amount not stated on its page |
| FinDS (at SIGMOD) | FinDS 2026 site, co-located with SIGMOD/PODS 2026 | Strong: data management for modern financial systems | 2026 papers stated non-archival, posted on workshop website. 2027 terms unverified |
| VLDB workshops | VLDB 2026 workshops page and workshop-proceedings page; VLDB 2027 workshop call and important-dates page | Strong: data-management workshops incl. quality and benchmarking workshops in 2026 | No publication fee stated on the VLDB pages fetched. Registration fees not checked (unverified) |
| ICDE workshops | IEEE ICDE site (edition table); ICDE 2026 site; ICDE 2027 site, workshop call, accepted-workshops page | Strong parent venue (IEEE data engineering) | No fee statement on the ICDE pages fetched. IEEE author charges unverified |
| CIKM workshops | SIGWEB CIKM page; CIKM 2025 official site; Crossref metadata for CIKM 2026 proceedings | Moderate to strong: information and knowledge management, database workshops tradition | ACM model applies generally. CIKM-specific 2026/27 amounts unverified |
| DataMod symposium | Springer conference-series page and DataMod 2024/2025 book pages | Weak: modelling methodologies (automata, Petri nets, process algebras in the 2025 description) | No author APC amount stated on the Springer pages fetched (unverified) |

## arXiv

- Category taxonomy (accessed 2026-12-10):
  https://arxiv.org/category_taxonomy
  - `cs.DB (Databases)`: "Covers database management, datamining, and
    data processing."
  - `cs.LG (Machine Learning)`: "cs.LG is also an appropriate primary
    category for applications of machine learning methods."
  - `stat.ML (Machine Learning)`: "Covers machine learning papers ...
    with a statistical or theoretical grounding."
- Live listings confirm both categories are active:
  https://arxiv.org/list/cs.DB/recent and
  https://arxiv.org/list/stat.ML/recent (both show Thu, 10 Dec 2026
  submissions at access time).
- Fit assessment: submit as `cs.DB` primary. Cross-list `cs.LG` or
  `stat.ML` only if the Phase 3 matcher is a substantial contribution;
  the taxonomy wording for `stat.ML` asks for a statistical or theoretical
  grounding, which a trained logistic matcher may or may not meet.
  Cross-listing is a judgement call for submission time, not verified here.
- Endorsement (accessed 2026-12-10):
  https://info.arxiv.org/help/endorsement.html
  - "arXiv requires that users be endorsed before submitting their first
    paper to arXiv or a new category."
  - An institutional email plus claimed papers can expedite endorsement;
    some accounts still need personal endorsement from an established
    arXiv author in the category. At least one positive endorsement is
    required per endorsement category.
  - "The endorsement process is not peer review."
- Author fee (accessed 2026-12-10):
  https://info.arxiv.org/help/submit/index.html states "While submission
  to arXiv is free for authors". No APC was found on that page.

## SIGMOD/PODS workshops, DaMoN, and FinDS

Parent conference, 2026 edition (accessed 2026-12-10):
https://2026.sigmod.org/ states the 2026 ACM SIGMOD/PODS Conference was
held in Bengaluru, India, May 31 to June 05, 2026, with "focused
workshops". Its affiliated-workshops page
(https://2026.sigmod.org/sigmod_workshops.shtml) lists, among others:

- DaMoN, Data Management on Modern Hardware, Monday June 1, 2026,
  https://damon-db.org/
- FinDS, Data Management for the Modern Financial Systems, Sunday
  May 31, 2026, https://finds-workshop.github.io/finds26/

### DaMoN 2026 (accessed 2026-12-10)

https://damon-db.org/

- "22nd International Workshop on Data Management on New Hardware
  (DaMoN)", held with ACM SIGMOD/PODS 2026, Monday June 1st, 2026.
- Topics include "new benchmarks for micro-architectural evaluation of
  database workloads" and "performance analysis of database workloads on
  modern hardware".
- Submission tracks on the page: full papers up to six pages excluding
  bibliography (ten pages camera-ready), short papers up to two pages
  excluding bibliography (four pages camera-ready).
- "all accepted papers will be published online in the ACM Digital
  Library" (stated on the page).
- Fit assessment: partial. DaMoN is about data management on modern
  hardware. A Spark SQL reconciliation benchmark fits best if framed
  around execution performance on modern hardware. A 2027 edition,
  deadline, and CFP were not confirmed on the page fetched: unverified.

### FinDS 2026 (accessed 2026-12-10)

https://finds-workshop.github.io/finds26/

- "Co-located with SIGMOD/PODS 2026", May 31, 2026, Bengaluru, India.
  Scope stated on the page includes storage and processing for financial
  data systems, data quality as a co-designed property, and
  high-throughput transactional workloads.
- Tracks on the page: full research papers (8 pages), short/vision
  papers (4 pages), double-anonymous review via OpenReview.
- Archival status stated on the page: "Accepted papers will be
  non-archival and posted on the workshop website." That is a real
  trade-off for a benchmark paper that wants an archival proceedings
  record. A 2027 edition and its archival terms are unverified.

### SIGMOD 2027 workshop routes (accessed 2026-12-10)

https://2027.sigmod.org/ and
https://2027.sigmod.org/calls_workshops.shtml

- SIGMOD/PODS 2027, Huntington Beach, California, June 13-18, 2027.
- Regular workshop proposals due **December 8, 2026** (already past at
  the access date). Regular-workshop proceedings are stated as
  "ACM Digital Library (typically)".
- **SIGMOD Future Topics workshops** (new track): proposals due
  **February 1, 2027**, notification March 1, 2027. Short papers of
  about four pages; publication venue is set by the organizers
  (the page gives arXiv or CEUR-WS as examples). This track was still
  open at the access date, per the fetched page.
- ACM fees: the SIGMOD 2026 homepage (above) states ACM moved all
  publications to open access from January 1, 2026, that authors at
  ACM Open institutions pay no APC, and that other authors pay an APC
  unless a waiver applies. It lists temporary subsidised 2026 amounts:
  $350 (no ACM/SIG member) / $250 (at least one member), and $175 / $125
  for authors from lower-middle-income countries. The ACM open-access
  page (https://www.acm.org/publications/openaccess, accessed
  2026-12-10) confirms the January 1, 2026 transition and unlimited
  no-APC publishing for corresponding authors at ACM Open institutions.
  2027 APC amounts were not stated on the 2027 pages fetched: unverified.

## VLDB workshops

VLDB 2026 (accessed 2026-12-10):

- https://vldb.org/2026/ states the 52nd International Conference on
  Very Large Data Bases, Boston, MA, USA, Aug 31 to Sep 4, 2026.
- https://vldb.org/2026/workshops.html lists the accepted 2026 workshops
  held Aug 31 and Sep 4, including QDB (15th International Workshop on
  Quality in Databases) and TPCTC (18th TPC Technology Conference on
  Performance Evaluation and Benchmarking). Those two are the closest
  topical matches for a data-quality/benchmarking paper. Their 2027
  editions are unverified.
- https://vldb.org/2026/Workshops/vldb.html is the VLDB 2026 workshop
  proceedings page, hosting the accepted workshop papers as PDFs.
- The VLDB 2026 workshop-proposal call
  (https://vldb.org/2026/call-for-workshops.html) states VLDB provides
  hosting and dissemination for workshop papers. No publication fee is
  stated on the pages fetched. Registration fees were not checked:
  unverified.

VLDB 2027 (accessed 2026-12-10):

- https://vldb.org/2027/ states the 53rd edition, Athens, Greece,
  Aug 23-27, 2027.
- https://vldb.org/2027/call-for-workshops.html: workshop proposals due
  **January 22, 2027**, notification February 1, 2027; workshops held
  Aug 23 and Aug 27, 2027.
- https://vldb.org/2027/important-dates.html: Research Track uses
  rolling monthly deadlines. Abstract due the 25th of the month before
  the paper deadline; paper due the 1st of every month until March 2027.
  This is a stretch route (main conference, not a workshop) and is
  recorded here only because the dates are verified on the primary page.

## ICDE workshops (IEEE)

Parent series (accessed 2026-12-10): https://ieee-icde.org/ lists the
42nd edition in 2026 (Montréal, Canada, https://icde2026.github.io/) and
a 2027 edition in Copenhagen, Denmark, and states that full proceedings
for every edition are available in the IEEE Xplore Digital Library.

- ICDE 2026: https://icde2026.github.io/ states the 42nd IEEE
  International Conference on Data Engineering, Montréal, Canada,
  May 4-8, 2026, with a workshops programme page. Its submission
  guidelines page (https://icde2026.github.io/submission-guidelines.html,
  accessed 2026-12-10) contains no author-fee statement. IEEE author or
  publication charges are therefore **unverified**, not "no APC".
- ICDE 2027: https://ieee-icde.org/2027 states the 43rd edition,
  Copenhagen, Denmark, May 17-21, 2027. Its workshop-proposals page
  (https://icde2027.github.io/cf-workshop-proposals.html, accessed
  2026-12-10) lists a workshop-proposal deadline of **October 15, 2026**
  (already past at the access date), workshops on May 17 or May 21, 2027,
  and camera-ready on or before March 10, 2027 (to be confirmed with
  proceedings chairs, per that page). Its accepted-workshops page
  (https://icde2027.github.io/workshops.html, accessed 2026-12-10)
  lists seven accepted 2027 workshops. None of the seven titles fetched
  is reconciliation-specific.
- Domain warning: https://icde.org/ is a different organisation (a
  distance-education council), verified by fetching it. Use only
  ieee-icde.org and the edition sites above for IEEE ICDE.

## CIKM workshops (ACM SIGWEB)

- Series page (accessed 2026-12-10): https://www.sigweb.org/cikm/ states
  CIKM has run since 1992, is SIGWEB-sponsored, and that proceedings of
  CIKM and associated workshops are available through the ACM Digital
  Library.
- Previous edition (accessed 2026-12-10): https://www.cikm2025.org/
  confirms CIKM 2025 ran with calls including workshops and tutorials,
  and states its proceedings are in the ACM Digital Library
  (DOI prefix 10.1145/3746252 on that page).
- 2026 edition (accessed 2026-12-10): Crossref publisher metadata for
  DOI 10.1145/3799682 (https://api.crossref.org/works/10.1145/3799682)
  records "Proceedings of the 35th ACM International Conference on
  Information and Knowledge Management", publisher ACM, event location
  Rome, Italy, sponsors SIGWEB and SIGIR, ISBN 9798400725395, published
  2026-11-06. Crossref also indexes workshop papers under the same DOI
  prefix (for example a KEIR @ CIKM 2026 workshop paper), which confirms
  CIKM 2026 had associated workshops.
- Unverified for CIKM: the official 2026 conference website domain (the
  candidate domains probed did not resolve at access time), 2026 workshop
  proposal deadlines, any 2027 edition details, and CIKM-specific APC
  amounts. The ACM open-access model in the SIGMOD section above applies
  to ACM-sponsored conferences generally; a CIKM-specific amount was not
  confirmed.

## DataMod symposium (Springer LNCS)

Verified via the publisher (accessed 2026-12-10):

- Series page https://link.springer.com/conference/datamod lists
  DataMod 2025 (Toledo, Spain, 10-11 November), DataMod 2024 (Aveiro,
  Portugal), DataMod 2023 (Eindhoven, Netherlands), DataMod 2021, and
  DataMod 2020.
- DataMod 2025 book page
  https://link.springer.com/book/10.1007/978-3-032-25552-5 records the
  13th International Symposium, DataMod 2025, Toledo, Spain,
  November 10-11, 2025, in Lecture Notes in Computer Science
  (LNCS volume 16421), with modelling methodologies described as
  "automata, agents, Petri nets, process algebras and rewriting systems".
  Series ISSN 0302-9743 and E-ISSN 1611-3349 are recorded on the page.
- Fit assessment: weak. The series exists and is archived by Springer,
  but its stated scope is model-based approaches, not data-systems
  benchmarking. A 2026 edition, CFP, and any author APC are unverified;
  the book purchase prices on the Springer page are reader prices, not
  author fees.

## Predatory-avoidance checklist

Apply to every candidate before submitting. A venue fails this check if
any item cannot be confirmed on a primary page.

- [ ] Publisher or society identified on the venue's own page
      (ACM, IEEE, VLDB, Springer Nature in the entries above).
- [ ] Proceedings archive named and reachable: ACM Digital Library,
      IEEE Xplore, VLDB-hosted workshop proceedings PDFs, or Springer
      LNCS, as applicable. Note non-archival exceptions explicitly
      (FinDS 2026 states non-archival).
- [ ] Identifiers recorded where the publisher gives them: DOI and ISBN
      for CIKM 2026 proceedings (above), LNCS ISSN/E-ISSN for DataMod
      (above). absence of identifiers is a warning sign, not proof.
- [ ] Domain matches the organisation: ieee-icde.org for IEEE ICDE
      (not icde.org, a different organisation), vldb.org for VLDB,
      *.sigmod.org for SIGMOD, arxiv.org for arXiv, link.springer.com
      for Springer. Beware look-alike domains in solicitation mail.
- [ ] Submission goes through the official system linked from the
      primary page (CMT and OpenReview links appear on the pages above).
      Never submit or pay through a link in unsolicited email.
- [ ] No guaranteed acceptance, no promised turnaround, no bulk
      solicitation. None of the primary pages fetched promise any of
      these; treat any venue that does as disqualifying.
- [ ] Fees, if any, are stated on the publisher or conference page
      (ACM amounts on the SIGMOD 2026 page are the model). "Fee not
      stated on pages fetched" stays unverified; it is never rewritten
      as "free" without a source sentence like arXiv's.
- [ ] Review model stated: single-blind (ICDE 2026 guidelines),
      double-anonymous (FinDS 2026), single-blind (DaMoN 2026). A venue
      with no review statement is a warning sign.
- [ ] Edition history is continuous and archived (DaMoN 22nd edition in
      2026; ICDE 42nd in 2026 per ieee-icde.org; DataMod editions listed
      by Springer). A first-edition venue with no archive needs extra
      scrutiny before paying anything.

## Unverified list

Nothing below is confirmed on a primary page at the access date
(2026-12-10). Do not cite these in a submission decision until checked.

- DaMoN 2027: existence of a 2027 edition, CFP, and deadlines.
- FinDS 2027: edition, CFP, and whether papers stay non-archival.
- SIGMOD 2027: APC amounts for 2027; which workshops are accepted.
- VLDB: registration fees (2026 and 2027); whether QDB and TPCTC run in
  2027; any publication fee for workshops beyond what the fetched pages
  state (they state none).
- ICDE/IEEE: author or publication charges, page charges, and open-access
  fees for ICDE 2026/2027. The ICDE 2027 workshop list numbering skips
  one slot in the fetched page; no claim is made about it.
- CIKM: official 2026 website domain; 2026 workshop proposal deadlines
  and workshop list from a primary conference page; 2027 edition,
  location, and deadlines; CIKM-specific APC amounts.
- DataMod: any 2026 (or later) edition, CFP, deadlines, and author APC
  terms. The Springer series page fetched lists no edition after 2025.
- arXiv: whether a first-time author in this project will need personal
  endorsement (depends on account history; the endorsement page gives
  the process, not the outcome). Whether `stat.ML` cross-listing would
  be accepted for this paper (editorial judgement at submission).
- All venues: registration and travel costs are separate from
  publication fees and are unchecked here except where a page above
  states otherwise.

<!-- expansion-2026-docs -->
## Venue decision flow

```mermaid
%%{init: {"look": "classic", "layout": "dagre", "flowchart": {"curve": "basis", "nodeSpacing": 40, "rankSpacing": 55, "padding": 12, "useMaxWidth": true}}}%%
flowchart TB
  accTitle: Venue selection flow
  accDescr: Free archival routes first, workshops where the benchmark story fits
    Q{"Archival or<br/>non-archival?"}
    Q -->|archival| ARX["arXiv cs.DB<br/>free, endorsement needed"]
    Q -->|workshop| WS{"Benchmark<br/>or systems fit?"}
    WS -->|benchmark| DAMON["DaMoN / FinDS<br/>SIGMOD workshops"]
    WS -->|systems| VLDB["VLDB workshops<br/>QDB, TPCTC"]
    ARX --> CHK["Predatory-avoidance<br/>checklist before submit"]
    DAMON --> CHK
    VLDB --> CHK
```

### Decision notes worth keeping current

- Re-verify every date on the primary page before acting. This file was
  built that way on 2026-12-10; workshop deadlines move annually.
- Non-archival workshop routes (FinDS is the model) let the same work
  appear later as a full paper, which matters more than speed.
- ACM routes carry APC exposure ($350/$250 subsidised in 2026, not 2027);
  price that into the choice between VLDB, ICDE, CIKM, and the free
  arXiv-first path.
- DataMod (Springer LNCS) stays a weak fit on scope, however good the
  venue feels. Weak scope fit plus LNCS is a bad trade for this paper.
- Anything on the unverified list below stays unverified until a primary
  page says otherwise. No secondary aggregator counts as evidence here.
