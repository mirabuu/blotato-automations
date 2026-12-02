// The example funnel of design.md, read from the document itself, so tests fail when the two drift apart.
import { readFileSync } from "node:fs";

/** The first ```json block of design.md: a `POST /automations` body. */
export const designExample = (): { client_id: string; social_account_id: string; name: string; definition: unknown } => {
  const design = readFileSync(new URL("../../design.md", import.meta.url), "utf8");
  const heading = /^## \d+\. Automation model$/m.exec(design);
  if (!heading) throw new Error("no Automation model section in design.md");
  const section = design.slice(heading.index);
  const block = /```json\n([\s\S]*?)\n```/.exec(section);
  if (!block) throw new Error("no json block in design.md");
  return JSON.parse(block[1]!);
};
