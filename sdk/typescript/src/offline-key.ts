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

export function scopeKey(endpoint: URL, db: string, module: string, scope: OfflineScope): string {
  if (endpoint.protocol !== "http:" && endpoint.protocol !== "https:") {
    throw new TypeError("Offline views require an HTTP or HTTPS endpoint");
  }
  // The client treats its base path as a directory, appending one slash when absent.
  const path = endpoint.pathname.replace(/\/$/, "");
  return JSON.stringify([
    endpoint.origin + path,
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
