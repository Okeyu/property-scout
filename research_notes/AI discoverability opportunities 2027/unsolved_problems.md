# Unsolved problems in AI discoverability (as of 30 December 2026)

## Which open problems are real, ranked? (objective)

**Evidence warning for the whole file.** Page fetching was blocked for every host tried (arxiv.org, digiday.com, searchengineland.com, thenewstack.io), so everything below comes from search-result summaries and excerpts, not full reads. Links point to the page the search attributed the claim to. Check any number at its link before publishing it. Tags: **[V]** vendor or interested party; **[2nd]** secondhand account of a primary source; **[A]** academic preprint, seen as abstract or excerpt only.

### Takeaway
The least-solved valuable problem is proving that an action changed anything: spending is up, proof is not. For a solo operator the best fits are (1) independent controlled testing, (2) finding and fixing wrong facts, and (3) doing both in a neglected niche (non-English, technical B2B). Dashboards and prompt-volume data are poor solo bets.

### Ranked list (ranking and solo-fit ratings are the researcher's inference; evidence is cited in the sections below)

| # | Open problem | Why hard | Who is attempting it, how far | Evidence someone pays | Solo / small team? | Platform-closure risk |
|---|---|---|---|---|---|---|
| 1 | Proving an action caused a visibility change (dashboard to action) | Noisy answers, engines change underneath, no holdouts | Academics (survey of 45 studies; one estimate with controls). Practitioner how-to guides. No native vendor control-group feature found, but absence not confirmed | Strong but indirect: 89% raised spend, 24% can prove return [V][2nd] | **Yes, best fit.** Needs method and discipline more than capital | Low |
| 2 | Wrong or stale brand facts, and verified correction | Errors sit in third-party pages and model memory; no correction desk | OpenAI Business Hub (profile fields only), Similarweb, Search Atlas, many guides. No independent test that fixes stick | Moderate: error rates documented; direct willingness-to-pay data not found | **Yes**, as audit plus fix plus recheck | Medium: basic company facts closing; specs, comparisons and third-party pages not |
| 3 | Non-English and technical B2B visibility | English-weighted retrieval; tiny query volumes; distributors blur sources | Peec, Lokalise, Stellarcast, MaxAEO, Adobe, Semrush: mostly small studies and content | Moderate: gap documented, budgets not | **Yes**, if you have language or domain knowledge | Low to medium |
| 4 | Getting picked by coding agents and other agents | Agents disagree, rely on memory, often build their own | Armature, Amplifying, Profound: good descriptive studies, little proof of what changes picks | Early: Armature already sells it to dev-tool firms | **Yes for technical people**; narrow buyer set, moving quickly | Medium |
| 5 | Linking AI visibility to pipeline | Missing referrers, later branded search, low volumes | OpenAI and Google first-party reports; self-reported fields; vendor models | Strong (ROI proof is a top stated challenge) | **Partly**: set-up service yes, definitive attribution no | Medium: platforms own the click data |
| 6 | Trust: spotting manipulation, compliant practice | Line between optimisation and poisoning unclear | Microsoft, Google policy, Chinese regulators, EU DSA | Weak so far for a standalone product | Partly: audit add-on and strong content topic | Medium to high |
| 7 | Real prompt-demand data | Only platforms hold the logs | Profound (licensed panel), Semrush, Ahrefs, others: modelled estimates | Strong: already sold | **No**: needs panel data | High: OpenAI could release it; has not |
| 8 | Measurement validity | Probabilistic, interface differs from API, personal context | Method largely known (repeat, report ranges); vendors adopting unevenly | Strong but crowded | As a method or audit yes, as a tool no | Medium |
| 9 | MCP server and ChatGPT app discovery | No ranking, popularity or performance data | Official registry, Smithery, Glama, PulseMCP, GitHub, MCPfinder, ToolRank | Weak | Buildable but low demand proof | **High** |
| 10 | Agent-readable sites and agentic checkout | Standards unsettled | Google/Shopify UCP, OpenAI/Stripe ACP, AP2, WebMCP | Mixed: large merchants yes, small unclear | Service work only; do not bet on one protocol | **High** |
| 11 | Local business visibility | Reviews and listings dominate | SOCi and the listings industry; OpenAI local claiming | Real, but low budgets per customer | Yes, but crowded and high-churn (inference) | High |

### Cited Findings
- Survey of 700 marketing decision-makers: 89% raised AI search spend, only 24% can prove a return (Peec AI survey, via a third-party repost) [V][2nd] — [iMark Infotech](https://www.imarkinfotech.com/89-raised-ai-search-spend-24-can-prove-it-returned-anything/)
- Contradicting picture: 97% of 250+ enterprise leaders self-report positive impact and 94% plan to spend more; the same survey lists measuring ROI among the biggest challenges [V] — [Conductor press release](https://www.businesswire.com/news/home/20260113439299/en/New-Conductor-Survey-of-Enterprise-CMOs-Shows-AEOGEO-Investment-Is-Accelerating-and-Late-Movers-Are-at-Risk)
- Marketers put an average 24% of search/content budget into AI visibility (Fractl) — [Search Engine Land](https://searchengineland.com/ai-search-marketers-call-it-seo-485574); 18% allocate nothing — [Digiday](https://digiday.com/marketing/marketers-shift-growing-shares-of-search-spending-to-geo/)
- Only 17% had a dedicated GEO/AEO strategy and budget (Clutch) — [Clutch](https://clutch.co/resources/geo-vs-seo-ppc-survey-report)
- Jobs: over a quarter of autumn US SEO/AI-search postings carry an AEO/GEO/AI-search label, up from 6% a year earlier, but total openings barely moved (about 1,480 a week vs 1,410 in autumn 2023). 73% of the labelled roles are manager level or above — [Search Engine Journal, Revelio Labs data](https://searchenginejournal.com/seo-ai-search-jobs-28-of-titles-now-say-aeo-geo-or-ai-search/602690)
- The tracking layer is heavily funded: Profound raised $96M at a $1B valuation in February 2026; a later $180M round at $1.8B is reported but unconfirmed. Peec AI reported $10M ARR in May 2026. Sitecore bought Scrunch in June 2026 [2nd] — [Softcircles](https://softcircles.com/blog/best-funded-ai-visibility-startups), [Nick Lafferty](https://nicklafferty.com/blog/profound-vs-peec-ai/)

### Inferences
- Hiring data suggests relabelling of existing search work, not a new profession. That favours positioning as a search or marketing specialist with a proof method over "GEO expert".
- Funding concentration makes a new general dashboard the weakest entry point.
- Problems 1, 2 and 3 combine into one offer: a repeated-measurement baseline, a fact audit, fixes on a test set, an untouched control set, and an honest report.

### Gaps
- No direct willingness-to-pay data (prices actually paid to freelancers for audits or testing), no churn figures and no community threads were found. Demand is inferred from budgets and surveys.
- Investor theses were not covered beyond funding rounds.

## Measurement validity: how variable are answers, and do synthetic prompts reflect real ones?

### Takeaway
Hypothesis confirmed. Single runs and rank positions are unreliable; how often a brand appears over many runs is usable. The method is known, so the remaining gap is honest application, plus real-user personalisation, which nobody has properly measured.

### Cited Findings
- SparkToro/Gumshoe: 12 prompts, each run 60-100 times per platform; under 1 in 100 chance of ChatGPT or Google AI returning the same list twice. Not peer reviewed; Gumshoe sells tracking [V] — [Search Engine Land](https://searchengineland.com/ai-recommendation-lists-rarely-repeat-study-468076), [Search Engine Journal](https://www.searchenginejournal.com/ai-recommendations-change-with-nearly-every-query-sparktoro/566242)
- Human-written prompts for the same need varied greatly, yet leading headphone brands still appeared in 55-77% of 994 responses to 142 prompts. Fishkin considers frequency useful and rank near-meaningless — [Search Engine Land](https://searchengineland.com/ai-recommendation-lists-rarely-repeat-study-468076); SparkToro follow-up on prompt wording — [SparkToro](https://sparktoro.com/blog/why-everyone-prompts-ai-differently/)
- "Don't Measure Once": visibility should be treated as a distribution [A] — [arXiv 2604.07585](https://arxiv.org/abs/2604.07585)
- Citation shares on Perplexity Search, SearchGPT and Gemini vary substantially between samples [A] — [arXiv 2603.08924](https://arxiv.org/html/2603.08924v2)
- Whether an item appears and whether it ranks first vary separately [A] — [arXiv 2611.30819](https://arxiv.org/pdf/2611.30819)
- API vs interface: about 1,000 prompts, at most about 32% of named brands shared; ChatGPT showed 12.1 cited sources in the interface vs 3.1 via API. Produced with support from a data-collection vendor [V] — [Surfer](https://surfer.ai/blog/llm-scraped-ai-answers-vs-api-results/)
- API and interface shared 13.6% of sources, but the ChatGPT interface shared only 16.7% with itself a day apart [V] — [getintel.ai](https://getintel.ai/blog/api-vs-real-chatgpt-interface/)
- 41% average shift in brand visibility between the two routes (555 prompts, 47 runs each) [V] — [Rhinegold](https://insights.rhinegold.de/compendium/api-vs-ui-llm-visibility/)
- Personalisation: 8,609 UK-based responses; geography was the clearest factor, and ChatGPT showed 16.0 points of history-associated divergence above normal variation — [EIN Presswire](https://www.einnews.com/pr_news/944542004/new-study-finds-ai-personalization-can-change-which-brands-chatgpt-and-gemini-recommend)
- Conflicting: a hotel test found memory changed wording but not reliably which hotels appeared; captured before OpenAI's June 2026 memory change [V] — [AISO](https://www.getaiso.com/blog/chatgpt_personalization_fanout_experiment)
- 24% of responses drew on stored memory (Evertune/Gener8) [V] — [Evertune](https://www.evertune.ai/resources/insights-on-ai/ai-memories-mention-a-brand)

### Inferences
- The getintel comparison matters: much of the apparent API error may be ordinary day-to-day churn. "API data is useless" is overstated without a same-method baseline.
- Any before/after claim made without repeated runs should be treated as unproven.

### Gaps
- No study found comparing synthetic prompt sets directly with real user prompt logs, nor real logged-in accounts with memory on at scale.

## Real prompt demand data: is there a trustworthy equivalent of search volume?

### Takeaway
No. Paid estimates exist and are directional only. First-party reports arrived in 2026 but do not reveal ChatGPT prompts.

### Cited Findings
- OpenAI launched Business Hub in beta on 10 November 2026, showing citations, profile views and click-throughs. Reported gaps: no prompt-level data, no API, and it counts website mentions, not brand mentions — [Digiday](https://digiday.com/marketing/chatgpt-is-about-to-show-brands-their-mention-count/), [zmedia](https://zmedia.co/news/chatgpt-business-hub-gives-brands-first-party-data-but-trust-and/)
- Google added generative AI reports to Search Console on 3 June 2026 — [Google Search Central](https://developers.google.com/search/blog/2026/06/gen-ai-performance-reports); rolled out worldwide by 31 August — [SE Roundtable](https://www.seroundtable.com/google-search-console-generative-ai-tools-live-41984.html). They split by page, country, device and date — [Google Help](https://support.google.com/webmasters/answer/16984139?hl=en). Sources disagree on whether clicks are included — [Practical Ecommerce](https://www.practicalecommerce.com/track-google-ai-traffic-to-your-store)
- Bing's AI Performance report came earlier; one trade source says it shows queries and pages — [ROI Revolution](https://roirevolution.com/?p=79082)
- Third-party prompt volumes come from panels and clickstream; critics say desktop Chrome plug-in samples miss mobile and app use — [Jaeckert & O'Daniel](https://www.jaeckert-odaniel.com/en/prompt-search-volume-real-data-or-all-guessed/), [Etalo](https://etalo.ai/en/blog/ai-prompt-volume/) [V]
- Profound uses a licensed consumer panel; for most non-US regions history starts in early 2026 — [Nick Lafferty](https://nicklafferty.com/blog/prompt-volume-aeo-explained/)
- Counterpoint: keyword volume is also modelled, so the contrast is weaker than it looks — [Search Shift](https://write.as/search-shift/can-you-trust-ai-search-volume-numbers-what-is-disclosed-vs-estimated)

### Inferences
- Not a solo data business. A small operator can instead build prompt sets from customer calls, sales emails, support tickets and Search Console, which big vendors cannot access.

### Gaps
- No independent audit of panel estimates against platform logs. OpenAI's plans for prompt data are unknown.

## Attribution and causality; do tools demonstrably change outcomes?

### Takeaway
Hypothesis confirmed, and it is the strongest gap. No published randomised study linking GEO work to revenue was found, and a 2026 review of 45 studies found no stable cross-platform effect from page edit to revenue.

### Cited Findings
- Critical survey of 45 studies (Olivier Martinez, July 2026, arXiv 2607.14035): none establishes a stable, long-run, cross-platform causal chain from edit to discovery, traffic and revenue. It rates "citation scores predict clicks, conversions or revenue" very low confidence. The often-quoted 40% gain came from a setup where the source was already supplied [2nd] — [VerityScore](https://verityscore.io/en/blog/does-geo-work-45-studies-evidence-2026/), [GEO Aura](https://geoaura.world/blog/geo-evidence-audit-2026)
- This is not "GEO is fake": some edits do change citation odds once a page has been retrieved [2nd] — [geocopy.io](https://www.geocopy.io/geo-research-2026)
- One estimate with controls: 1.82x effect (95% interval 1.31-2.54), while untreated pages had already grown 3.5x [2nd] — [VerityScore](https://verityscore.io/en/blog/does-geo-work-45-studies-evidence-2026/)
- A June 2026 large-scale study proposes protocols for testing whether recommendations causally improve visibility, and finds visibility varies strongly with brand maturity [A] — [arXiv 2606.20065](https://arxiv.org/html/2606.20065)
- Otterly reported schema raising AI Overviews and AI Mode citations but lowering them on ChatGPT, Gemini and Copilot [V] — [Speaker Deck](https://speakerdeck.com/thomaspeham/geo-experiments-2026-what-we-tested-what-failed-and-what-actually-works)
- Control-group prompts are published as a manual method — [Joshua Jackai](https://joshuajackai.com/ai-visibility-experiment-roadmap/); CMSWire suggests 5-10 pages over about six weeks against unmodified pages — [CMSWire](https://www.cmswire.com/digital-experience/is-aeo-actually-working-the-data-behind-the-hype/)
- Agency executives treat tools as a benchmark, not a source of truth — [Digiday](https://digiday.com/marketing/marketers-question-expensive-ai-visibility-tools-as-inconsistent-results-fuel-skepticism/)
- Of 645 B2B software demo forms, 15.8% ask how the buyer heard of the company and 5.9% offer an AI assistant as an answer [V] — [Market Analyticx](https://marketanalyticx.com/resources/ai-attribution-gap/)

### Inferences
- The 3.5x rise on untreated pages is the key lesson: a before/after case study without a control would have badly overstated the effect. Many vendor case studies have this flaw.
- Adding an AI option to demo forms is a cheap first step. It gives evidence of influence, not proof of cause.
- Revenue proof is likely out of reach for low-volume B2B sites; citation and accuracy changes are testable.

### Gaps
- Product docs for Profound, Peec and others were not checked for test/control features. Confirm this before claiming "no one offers it".
- No independent B2B conversion study for AI-referred leads was found.

## Accuracy: wrong or outdated brand facts and correction

### Takeaway
A real, documented problem, half-closed for basic company details. Open parts are pricing, specifications, comparisons, third-party sources, and proof that corrections hold.

### Cited Findings
- ChatGPT quoted the wrong price in 13 of 38 cases when naming a top-100 US retailer as cheapest [V] — [CMSWire press release](https://www.cmswire.com/the-wire/chatgpt-misquoted-a-third-of-us-retailer-prices-ahead-of-black-friday-core-dna-finds/)
- Brands marked about 1 in 9 facts wrong in AI Overviews and Perplexity and about 1 in 12 in ChatGPT; pricing was worst at 13.5%. Opt-in sample [V] — [Omnius](https://www.omnius.so/blog/how-accurate-is-ai)
- Three months after a Peacock price rise, 11 of 21 cited pages showed old prices and 3 of 7 engines quoted them [V] — [Search Atlas](https://searchatlas.com/blog/when-public-sources-disagree-ai-search-study/)
- Counter-evidence: Seer found inaccurate answers rare; 46% of 5,496 scored responses were non-answers — [Seer Interactive](https://www.seerinteractive.com/insights/ai-brand-accuracy-study)
- Already partly filled: a claimed Business Hub profile lets owners correct website, description, logo and policies and connect a catalogue. It reportedly does not change visibility or control what ChatGPT cites. Local claiming is limited to existing US listings [2nd] — [Brandlight](https://brandlight.ai/blog/chatgpt-business-hub), [First Answer](https://firstanswer.ai/blog/businesses-in-chatgpt-business-hub/)
- Correction-time claims conflict: 2-7 days or 2-4 weeks for search-based answers, months for model memory; all vendor estimates — [Prefer](https://tryprefer.com/learn/answers/how-long-chatgpt-updates-brand/), [MaxAEO](https://maxaeo.ai/blog/update-business-info-chatgpt/)
- Similarweb already publishes a find-and-fix process [V] — [Similarweb](https://aisearch.similarweb.com/blog/find-and-fix-ai-misinformation/)

### Inferences
- A public, dated correction log (what was wrong, which source was fixed, how long each engine took) would be original evidence and good content, and one person can do it.

### Gaps
- No independent measurement of correction success or duration.

## Agents as buyers and users

### Takeaway
Coding-agent selection is the most commercially real part today. App and MCP discovery is genuinely poor, but platforms control it. Checkout protocols have moved repeatedly.

### Cited Findings
- Armature (16,893 sessions, 75 repositories): three agents chose the same tool in 42% of comparable cases. Codex searched the web in 94% of sessions, Claude Code in about 30%. One payments vendor was cited 139 times and chosen zero times. Armature sells to dev-tool firms [V][2nd] — [Security Boulevard](https://securityboulevard.com/2026/12/how-ai-coding-agents-choose-developer-tools-what-four-2026-studies-show/), [The New Stack](https://thenewstack.io/coding-agents-tool-choice/)
- Amplifying: custom-built was Claude Code's most common pick (12%, 252 of 2,073); where it picks vendors it is decisive (GitHub Actions 94%, Stripe 91%) — [Amplifying](https://amplifying.ai/research/claude-code-picks)
- Agents added new dependencies in only 1.3% of 26,760 pull requests [A] — [arXiv 2512.11589](https://arxiv.org/abs/2512.11589)
- ChatGPT apps: developers report no traffic and static category pages — [OpenAI developer forum](https://community.openai.com/t/when-do-our-apps-surface-to-users-clarification-requested/1379612); about 4,000 listings with no ranking or popularity shown — [BigIdeasDB](https://bigideasdb.com/chatgpt-apps-directory-market-map)
- MCP discovery already has many players; the official registry is a metadata layer — [TrueFoundry](https://www.truefoundry.com/blog/best-mcp-registries). "Server Cards" are reportedly on the MCP roadmap — [Innvesti](https://innvesti.com/reports/mcp-server-cards-roadmap-discovery-tools-2026/). About 73% of scanned repositories lack tool definitions [V] — [ToolRank](https://toolrank.dev/blog/2026-06-07-500-mcp-servers-scored-how-73-of-repositories-are-missing-cr/)
- **ACP**: OpenAI retreated from standalone Instant Checkout in March 2026, with roughly 12-30 Shopify merchants ever live (sources conflict). ACP continues for product discovery; some in-chat checkout may remain — [Presenc](https://presenc.ai/research/chatgpt-instant-checkout-shutdown-analysis-2026), [eSEOspace](https://eseospace.com/blog/what-happened-to-chatgpt-instant-checkout/)
- **UCP**: Google checkout eligibility covers the US, Canada and Australia; no EU date found; UK status unclear — [Google Merchant Center Help](https://support.google.com/merchants/answer/16837055?hl=en-my), [UCP country guide](https://universalcommerceprotocol.fr/en/resources/google-ucp-checkout-country-availability/)
- **AP2**: reported as moved to the FIDO Alliance in April 2026 [2nd] — [Digital Applied](https://www.digitalapplied.com/blog/agentic-commerce-standards-ucp-acp-ap2-2026-merchant-guide)
- **Agent-readable sites**: 27% of 50,074 popular sites ship llms.txt (the author also gives 29%) — [a14y](https://a14y.dev/research/state-of-agent-readability/). WebMCP is a Chrome trial and draft; a reported Ahrefs study found 97% of llms.txt files got zero requests in May 2026, unverified — [Cosmos](https://www.cosmos.studio/blog/agent-accessibility-guidelines), [AI Rank Lab](https://www.airanklab.com/blog/agent-ready-website-checklist)

### Inferences
- "Cited 139 times, chosen zero" shows that mention tracking can measure the wrong thing where agents decide.
- llms.txt is a weak product to sell; testing whether agents can finish real tasks on a site is more defensible, though demand is unproven.

### Gaps
- No official app usage data, no proof of which changes raise agent selection, no merchant counts for UCP.

## Underserved groups

### Takeaway
Non-English and technical B2B are under-measured. Local is a real need, but not an empty market.

### Cited Findings
- Twelve B2B SaaS brands averaged a 38.2% mention rate in English vs 17.3% for the same questions in German (4,000 answers) [V] — [MaxAEO](https://maxaeo.ai/blog/multilingual-ai-search-visibility/)
- German-English Perplexity answers shared 11% of brands vs 74% between two German answers; ten questions, 640 answers [V] — [ContentGrip](https://www.contentgrip.com/stellarcast-ai-visibility-local-language/)
- 43% of ChatGPT background searches for non-English prompts ran in English (Peec AI, 10M+ prompts) [V][2nd] — [Multilingual](https://multilingual.com/the-language-bias-in-ai-search-is-costing-you-rankings/)
- Counter-evidence: another audit found only a 1-point German/English gap, with domestic firms holding a 4x advantage in German answers — [Everything PR](https://everything-pr.com/german-ai-citation-audit)
- Industrial firms had the lowest visibility of the sectors tested in a 200+ company B2B benchmark [V] — [DEV Community](https://dev.to/elogic_commerce/paul-okhrems-geo-visibility-benchmarks-2026-free-research-on-how-b2b-brands-appear-in-ai-search-4eb9)
- Industrial is the second least concentrated of 22 categories (top three brands hold 42.2%); distributor networks are a citation risk [V] — [Adobe](https://business.adobe.com/blog/why-being-known-isnt-enough-in-search)
- Caution on demand: AI tools drove just 0.48% of sessions to manufacturing sites [V] — [PPC Land, Semrush data](https://ppc.land/only-0-48-of-manufacturing-site-traffic-comes-from-ai-semrush-finds/). AI Overviews rose from 38% to 57% of search volume across 458 manufacturing keywords, January to July 2026 [V] — [Semrush](https://www.semrush.com/blog/manufacturing-seo-ai-search/)
- Local: ChatGPT recommended 1.2% of 350,000+ locations vs 35.9% in Google's local 3-pack; profile data about 68% accurate on ChatGPT and Perplexity [V] — [Search Engine Land, SOCi data](https://searchengineland.com/ai-local-visibility-report-2026-468085)

### Inferences
- Low concentration plus low visibility suggests technical B2B categories are still winnable. Low traffic means the pitch must be shortlist influence, not visits.
- Large tools do offer multi-language tracking, so the gap is native-language judgement and source-building, not software.

### Gaps
- No study found measuring engineers or industrial buyers forming shortlists in AI assistants. This is a good original-research topic.
- Small-company willingness to pay was not evidenced.

## Trust, manipulation and regulation

### Takeaway
Rules tightened sharply in 2026. That closes off cheap tactics and helps operators who can show clean methods.

### Cited Findings
- Microsoft found 50 distinct "Summarize with AI" memory-manipulation prompts in 60 days — [Microsoft](https://www.microsoft.com/security/blog/2026/02/10/ai-recommendation-poisoning/); from 31 real companies — [Search Engine Journal](https://www.searchenginejournal.com/microsoft-summarize-with-ai-buttons-used-to-poison-ai-recommendations/541183)
- Google's spam policies now cover manipulating generative AI answers (15 May 2026); enforcement is unclear, and AI optimisation itself is not banned — [Search Engine Journal](https://www.searchenginejournal.com/googles-spam-update-now-reaches-ai-answers-enforcement-is-hard/580535/), [Gizmodo](https://gizmodo.com/googles-spam-policies-now-apply-to-attempts-to-manipulate-ai-2000759393)
- China: two Guangdong businesses fined for manipulating AI search — [MLex](https://www.mlex.com/mlex/articles/2537609)
- EU: ChatGPT was designated a very large online search engine under the DSA on 31 August 2026; extra duties start around January 2027 — [SKW Schwarz](https://www.skwschwarz.de/en/news/ki-flash-chatgpt-large-online-search-engine-dsa), [Search Engine Journal](https://www.searchenginejournal.com/chatgpt-is-now-a-very-large-online-search-engine-in-the-eu/587801/)
- Researchers call for governance of GEO concentration and disclosure [A] — [arXiv 2606.12439](https://arxiv.org/pdf/2606.12439)

### Inferences
- DSA transparency and data access could eventually produce better public data on ChatGPT in Europe. This is speculative.

### Gaps
- No FTC action or rule specific to AI-recommendation disclosure was found; the search was not exhaustive.

## Which problems might platforms solve or close off?

### Takeaway
Platforms are closing basic reporting, profile facts and checkout. They have little reason to tell brands what works, prove cause across rivals, or fix third-party sources.

### Cited Findings
- Being closed: citation and click reporting on each platform's own surface (OpenAI Business Hub, Google Search Console, Bing); basic company facts (Business Hub); checkout (UCP, ACP); manipulative tactics (Google policy). Sources are in the sections above.
- Still withheld in reporting on Business Hub: prompts, API access, brand mentions without links, share of voice — [Digiday](https://digiday.com/marketing/chatgpt-is-about-to-show-brands-their-mention-count/)

### Inferences
- **Likely closed within 12-24 months:** citation counts, simple profile corrections, app and MCP directory search, checkout plumbing.
- **Likely to stay open:** cross-platform comparison, independent causal testing, fixing third-party facts, native-language and technical-category expertise, clean-practice audits.
- What would change the ranking: OpenAI releasing prompt-level data (kills most of #7, changes #5), or a major vendor shipping credible test/control features (weakens #1 as a product, less so as a service).

### Gaps
- No platform roadmap confirms these timings; they are judgement.
