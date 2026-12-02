import { parseAutomationDefinition, type AutomationDefinition } from "../automation/dsl.js";
import { query, queryOne, type Tx } from "../db/pool.js";
import type { AutomationRow } from "../db/rows.js";

/**
 * The matcher's two per-process caches over automation tables: immutable
 * version definitions (used by the advancer too) and an account's active
 * automations.
 */

/** Versions are immutable, so the cache never needs invalidation. */
const definitionByVersionId = new Map<string, AutomationDefinition>();
/** Tests only: a test that rewrites a stored version must not see the previous test's parse of the same id. */
export const clearDefinitionCacheForTests = (): void => definitionByVersionId.clear();
export const loadDefinitionOfVersion = async (tx: Tx, versionId: string): Promise<AutomationDefinition> => {
  const hit = definitionByVersionId.get(versionId);
  if (hit) return hit;
  const row = await queryOne<{ definition: unknown }>(tx, `select definition from automation_versions where id = $1`, [versionId]);
  if (!row) throw new Error(`missing automation version ${versionId}`);
  const definition = parseAutomationDefinition(row.definition);
  definitionByVersionId.set(versionId, definition);
  return definition;
};

/**
 * Active automations for an account: its own plus the client's account-less ones.
 * Cached per process for 30 s and invalidated by NOTIFY `automations` (create,
 * publish, disable and enable all fire it), so a missed notification costs ≤ 30 s.
 */
export class AutomationCache {
  private activeByAccountId = new Map<string, { cachedAt: number; automations: AutomationRow[] }>();
  constructor(private readonly ttlMs = 30_000) {}
  invalidate(): void { this.activeByAccountId.clear(); }
  async activeAutomationsForAccount(tx: Tx, socialAccountId: string, clientId: string): Promise<AutomationRow[]> {
    const hit = this.activeByAccountId.get(socialAccountId);
    if (hit && Date.now() - hit.cachedAt < this.ttlMs) return hit.automations;
    const automations = await query<AutomationRow>(
      tx,
      `select * from automations
       where status = 'active' and current_version_id is not null
         and (social_account_id = $1 or (client_id = $2 and social_account_id is null))
       order by priority asc, id asc`,
      [socialAccountId, clientId],
    );
    this.activeByAccountId.set(socialAccountId, { cachedAt: Date.now(), automations });
    return automations;
  }
}
