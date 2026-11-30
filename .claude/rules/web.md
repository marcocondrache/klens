---
paths:
  - "web/**"
---

# Web

- Keep strict types.
- Build UI from the existing components in `web/src/components/ui` before you write new ones.
- Those components wrap `@ui-sdk/react` and style it with Tailwind. Before using or extending ui-sdk, follow the ui-sdk skill if it's installed, and read `web/node_modules/@ui-sdk/react/docs/llms.txt` and the page of each component you touch. To build a new component, also search `core.md` by heading and read `rendering.md` next to it.
