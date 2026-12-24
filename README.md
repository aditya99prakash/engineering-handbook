# Engineering Systems Handbook

A book-style reference for system design, distributed systems, storage, concurrency and object-oriented design.

This repository is the canonical home for the handbook. It is designed as a long-form technical book with substantial chapters, architecture diagrams, UML, data-flow illustrations, code and source notes—not as a simplified topic dashboard.

## Start here

- **[Read the book online](reader.html)** — single-file offline-capable HTML reader.
- **[Engineering Systems Handbook (Markdown)](ENGINEERING_SYSTEMS_HANDBOOK.md)** — editable source manuscript.
- **[PDF edition](book/Engineering_Systems_Handbook.pdf)** — print-friendly edition.
- **[EPUB edition](book/Engineering_Systems_Handbook.epub)** — e-reader edition.
- **[DOCX edition](book/Engineering_Systems_Handbook.docx)** — editable Word edition.
- **[Source and evidence notes](HISTORY-RECOVERY.md)** — recovered source inventory and known gaps.
- **[Content structure](CONTENT-STRUCTURE.md)** — chapter taxonomy and grouping rationale.

## Current edition

**Edition 1.0 · 24 December 2026**

The manuscript is approximately 27,800 words across 31 chapters and appendices, with 37 figure placements covering 36 unique diagrams. It combines the earlier recovered engineering discussions with the two Hello Interview note exports supplied for this edition.

### Book structure

1. **Reasoning about systems and data** — capacity planning, database indexes, PostgreSQL, Flink, ZooKeeper, vector search.
2. **High-level system designs** — Yelp, Instagram, distributed cache, auction, scheduler, news aggregator, payments, ChatGPT-style serving, Google Docs and metrics monitoring.
3. **Earlier design discussions** — Calendar, WhatsApp messaging, rate limiter, LinkedIn design notebook, metrics correctness, CDC/outbox and Elasticsearch PDF search.
4. **Low-level design and concurrency** — composable file search, notification router, WhatsApp read receipts, movie booking, producer-consumer, delayed scheduler, GoF patterns and URL fetcher.

## Diagrams

Every architecture and UML figure has source material under [book-assets/](book-assets/). Graphviz diagrams include editable `.dot` source, rendered PNG and SVG variants. The book embeds PNG figures for compatibility with common document readers.

## Reading online

GitHub Pages can host the book reader. To enable it, open **Settings → Pages**, select **Deploy from a branch**, choose `main` and `/` (root), then save. The reader is static HTML and needs no backend.

## Source discipline

The handbook distinguishes source-derived content from expanded explanations and open design choices. Where the original discussions were incomplete, chapters are explicitly marked as recovered notes or prompt-only material. Future chat exports and notes can be added as new source batches without pretending that inaccessible historical conversations were recovered.

## License

Personal knowledge base. Unless a license is added explicitly, all rights are reserved by the repository owner.
