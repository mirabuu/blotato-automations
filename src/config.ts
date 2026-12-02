export type Config = Readonly<{
  databaseUrl: string;
  port: number;
}>;

const requireEnv = (name: string, fallback?: string): string => {
  const value = process.env[name];
  if (value !== undefined && value !== "") return value;
  if (fallback !== undefined) return fallback;
  throw new Error(`Missing env ${name}`);
};

/** Read `.env` if there is one; variables already set in the environment win. */
export const loadDotEnv = (): void => {
  try { process.loadEnvFile(); } catch { /* no .env: the environment and the defaults apply */ }
};

export const loadConfig = (): Config => {
  loadDotEnv();
  return {
    databaseUrl: requireEnv("DATABASE_URL", "postgres://localhost:5432/blotato_automations"),
    port: Number(requireEnv("PORT", "3000")),
  };
};
