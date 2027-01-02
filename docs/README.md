# Apache Paimon Documentation

This directory contains the source for the Apache Paimon documentation site, built with [Docusaurus 3](https://docusaurus.io/).

## Prerequisites

- Node.js >= 18
- Yarn (`npm install -g yarn`)
- Git to fetch the Paimon Rust and PyPaimon guides

## Quick Start

```bash
# Install dependencies
yarn install

# Start development server (with hot reload)
yarn start
```

The site will be available at http://localhost:3000/docs/master/.

## Build

```bash
# Validate the REST OpenAPI contracts
yarn test:rest-openapi

# Production build
yarn build

# Preview the production build locally
yarn serve
```

## PyPaimon and Paimon Rust guides

Edit both sections in [apache/paimon-rust](https://github.com/apache/paimon-rust/tree/main/docs).
`yarn start` and `yarn build` generate the site files from one checkout.
The public paths stay under `/docs/<version>/pypaimon/` and `/docs/<version>/rust/`.

| Content | Source in paimon-rust |
| --- | --- |
| PyPaimon Markdown and MDX | `docs/pypaimon/pages/` |
| PyPaimon navigation | `docs/pypaimon/sidebar.json` |
| PyPaimon diagrams | `docs/static/img/` |
| Rust Markdown and MDX | `docs/rust/pages/` |
| Rust navigation | `docs/rust/sidebar.json` |

For either section, update the page and its sidebar in the same Rust PR.
The build copies both sections verbatim. The generated directories are ignored
by Git. To preview an unpublished change, run these commands in this directory.

```bash
PAIMON_RUST_DIR=/path/to/paimon-rust yarn start
# After editing, refresh the generated files in another terminal.
PAIMON_RUST_DIR=/path/to/paimon-rust yarn sync:rust
```

### Version selection

Paimon `master` tracks Rust `main`. A release such as `release-2.2` tracks
the identically named branch in `apache/paimon-rust`. The version in the
website's base URL takes precedence over the configured branch or checkout.
Pull request builds use the target branch. Edit links follow the same mapping.

Create the matching Rust release branch before publishing that version.
The build stops if the branch is missing. Both sections use the same commit
from the selected branch on each build. Downloads are cached by commit under
`node_modules/.cache/paimon-rust/`. Set `PAIMON_RUST_DIR` for a local
preview without fetching from GitHub.

While the two 2.2 branches are being cut, only the documentation CI job sets
`PAIMON_RUST_PREVIEW_SHA`. It previews a fixed commit and emits a warning if
`release-2.2` is absent. The matching branch takes precedence as soon as it
exists. Keep this variable unset for website builds.

## Project Structure

```
docs/
├── docs/              # Markdown/MDX content files
├── generated/         # Auto-generated config tables (from paimon-docs module)
├── src/
│   ├── components/    # Custom React components (Stable, Unstable, ConfigTable, etc.)
│   ├── css/           # Custom styles
│   └── plugins/       # Remark plugins (variable interpolation)
├── static/            # Static assets (images, logos, OpenAPI spec)
├── scripts/           # Documentation validation and migration utilities
├── docusaurus.config.js
├── sidebars.js
└── package.json
```

## Regenerating Config Tables

The `*_configuration.html` tables in `generated/` are produced by the `paimon-docs` Maven module. The generator only runs with the `generate-docs` profile. To regenerate:

```bash
cd .. && mvn package -Pgenerate-docs -pl paimon-docs -nsu -DskipTests -am
```

## Adding a New Page

1. Create a `.md` (or `.mdx` if you need React components like Tabs) file under `docs/`
2. Add frontmatter:
   ```yaml
   ---
   title: "Page Title"
   ---
   ```
3. Add the page's document ID to the appropriate category in `sidebars.js`.
   Sidebar entries and their order are configured explicitly.

## Using Tabs

```mdx
import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

<Tabs groupId="engine">
<TabItem value="flink" label="Flink">

Flink content here.

</TabItem>
<TabItem value="spark" label="Spark">

Spark content here.

</TabItem>
</Tabs>
```

## Version Variables

Use `@@VERSION@@` in markdown and it will be replaced with the current version (`1.5-SNAPSHOT`) at build time. Other available tokens:

- `@@VERSION@@` — Paimon version
- `@@FLINK_VERSION@@` — Flink version
- `@@BRANCH@@` — Git branch
- `@@GITHUB_REPO@@` — GitHub repo URL
