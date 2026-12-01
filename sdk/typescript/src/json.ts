/** JSON carried by the module's authorization hook and call arguments. */
export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };

/** For JSON.parse revivers and JSON.stringify replacers operating on wire values. */
export function sortJsonObject(_key: string, value: Json): Json {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return value;
  const entries = Object.entries(value);
  entries.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
  return Object.fromEntries(entries);
}
