import { sortJsonObject } from "./json.js";

/** Stable, opaque local identifiers supplied by the signed-in application. */
export interface OfflineScope {
  readonly account: string;
  readonly organization?: string;
}

function nonempty(value: string, label: string): string {
  if (typeof value !== "string" || value.length === 0) {
    throw new TypeError(`Offline views require a nonempty ${label}`);
  }
  return value;
}

/** Recognize the original address that could have come from any mount at this origin. */
export function isLegacyOriginScope(scope: string): boolean {
  try {
    const parts: unknown = JSON.parse(scope);
    if (!Array.isArray(parts) || parts.length !== 5 || typeof parts[0] !== "string") return false;
    const url = new URL(parts[0]);
    return (url.protocol === "https:" || url.protocol === "http:") && parts[0] === url.origin;
  } catch {
    return false;
  }
}

export function scopeKey(base: URL, db: string, module: string, scope: OfflineScope): string {
  // base is the same normalized directory used to resolve v1/watch. Keep the
  // existing mount addresses (one directory separator omitted on disk). Give
  // root an explicit address distinct from both legacy origins and the // mount.
  const deployment = base.pathname === "/" ? [base.href] : base.href.slice(0, -1);
  return JSON.stringify([
    deployment,
    db,
    module,
    nonempty(scope.account, "account ID"),
    scope.organization === undefined ? null : nonempty(scope.organization, "organization ID"),
  ]);
}

export function viewKey(version: string, name: string, wireArgs: unknown): string {
  nonempty(version, "view version");
  // Work from the wire encoding. A getter or toJSON on the caller's arguments
  // must never run a second time and select a different view from the request.
  return JSON.stringify([version, name, wireArgs], sortJsonObject);
}
