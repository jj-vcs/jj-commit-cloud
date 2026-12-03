# Documentation and RFC Instructions

Apply these conventions alongside [AGENTS.md](../AGENTS.md) when drafting or editing design documents, RFCs, data-model specifications, and guides under `docs/` or [README.md](../README.md).

## Document Structure and Engineering Proposals

* **Bottom-Line-Up-Front (BLUF) Summary:** Open every design document, RFC, and specification with `## Summary` stating the final architectural decisions and chosen approach upfront. When requesting a decision, list the decision questions, candidate options, trade-offs, and recommended default in `## Summary`.
* **No Self-Referential Preambles:** Never open documents or sections with meta-phrases ("This document outlines...", "This RFC proposes..."). Start with system behavior, constraints, or decisions.
* **Separate Current Code From Planned Design:** Distinguish what runs on `main` today from planned architecture, and add CLI commands to quickstart guides in the commits that implement them. Every relative link must resolve to a path present in that commit.
* **Ground Designs in Precedent and Trade-Offs:** Build on `jj_lib` traits (`Backend`, `OpStore`, `OpHeadsStore`, `IndexStore`, `WorkingCopy`), `MergedTree`, and [gitoxide](https://github.com/GitoxideLabs/gitoxide), compare options in compact trade-off tables, illustrate protocols with a 5-to-10 line concrete scenario, sequence invasive changes behind measurement gates, and keep proposals under 4,000 words.

## Prose Style, Naming, and Linking

* **Direct Language (No `-ly` Adverbs or Weasel Words):** Strip subjective `-ly` adverbs (*typically*, *seamlessly*, *easily*, *simply*, *significantly*), marketing adjectives (*robust*, *revolutionary*), and weasel words. Substantiate superlatives with measurements.
* **Propose, Don't Oppose:** Open sentences with affirmative descriptions rather than opposition ("Rather than...", "Instead of...", "Unlike Git...").
* **Headings, Lists, and Dashes:** Use unnumbered, unbolded headings (`# Title`, `## Section`), bold only short bullet lead-in labels (`* **Latency:** ...`) in flat lists, avoid stuffed parentheticals, and use periods, commas, or colons instead of em dashes or clause-separating dashes.
* **Naming and Backticks:** Refer to the VCS as jj (mention "Jujutsu" at most once in [README.md](../README.md)). Reserve backticks for CLI invocations (`jj status`, `jj fix -s @`), flags (`--store-type`), environment variables, and literal code/file identifiers (`BackendService`, `OpStoreService`, `CommitId`, `Merge<TreeId>`). Write project, binary, and cloud service names without backticks (jj, JJ Server, jj-server, jj-server-daemon, jj-vfs, [Cloud Spanner](https://cloud.google.com/spanner), [Cloud Storage](https://cloud.google.com/storage)), linking first mentions.
* **Relative In-Repo Links:** Link repository files with relative paths without backticks, such as [server/src/store/mod.rs](../server/src/store/mod.rs), so links work across forks and branches. Never include `file:///` links.

## Diagram Conventions (Mermaid)

Use Mermaid `flowchart` and `sequenceDiagram` blocks under 850px wide with `<br/>` breaks, matching [README.md](../README.md): rounded boxes (`rx:10,ry:10`), curvy `basis` edges, `#4C7BD9` 1.5px arrows, and no green or yellow fills. Omit `"theme"` on flowcharts (and `color:` on translucent nodes) so GitHub auto-switches Light/Dark text and edge labels, using translucent 8-digit hex fills for nodes and subgraphs (`fill:#4C7BD912,stroke:#4C7BD966,rx:12,ry:12`). Set `subGraphTitleMargin` when arrows enter subgraphs from above. Use cylinders only for storage systems, not tables.

* **Palette:** Indigo (#4051B5/#6C7EE1, white text) for focal server, project, gate, runner, or final step; subtle blue (#4C7BD90F/#4C7BD9) for clients, hierarchy workspaces, or steps; medium blue (#4C7BD924/#4C7BD9) for project graph, hierarchy repos, coordinators, or metadata stores; sky blue (#2F9FDF24/#2F9FDF) for object stores or blob metadata; amber (#E07A3824/#D9732B) for repo OpLog, views, or repo tables; violet (#8E6CC424/#8E6CC4) for caches, verification, or tooling.
* **Edges and sequences:** Use `-->` for primary or `INTERLEAVE` edges, `-.->` for optional, fallback, planned, or reference edges, and `stroke-dasharray:5 4` on any role for companion, external, fallback, or planned items. Style sequences with `theme: "base"`, indigo actors (#4051B5/#6C7EE1, white text), #223052 notes and `par`/`alt` boxes (#EDF2FA text), and #4C7BD9 lifelines and text; omit semicolons in `Note` lines. Add an HTML comment above each diagram for its palette and edits:

<!--
Diagram styling and update instructions:
- Mermaid flowchart TD with Light/Dark-adaptive translucent jj palette and curvy basis arrows.
- Edit nodes or edges below and preview in Markdown.
-->
```mermaid
%%{init: {"themeVariables": {"fontSize": "13px"}, "flowchart": {"curve": "basis", "nodeSpacing": 22, "rankSpacing": 36, "padding": 10}}}%%
flowchart TD
    classDef client fill:#4C7BD90F,stroke:#4C7BD9,stroke-width:1.5px,rx:10,ry:10;
    classDef server fill:#4051B5,stroke:#6C7EE1,stroke-width:1.5px,color:#FFFFFF,rx:10,ry:10;
    classDef store fill:#4C7BD924,stroke:#4C7BD9,stroke-width:1.5px;

    Cli("jj CLI<br/>Standard jj + jj server"):::client
    Lib("jj-server-lib<br/>Backend & OpStore"):::client
    Server("jj-server<br/>BackendService & OpStoreService"):::server
    Store[("CompositeStore<br/>MetadataStore & BlobStore")]:::store

    Cli --> Lib -->|"HTTP/2 gRPC"| Server --> Store

    linkStyle default stroke:#4C7BD9,stroke-width:1.5px
```
