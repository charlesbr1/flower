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
  // The client resolves its absolute /v1 paths against the endpoint origin.
  if (endpoint.protocol !== "http:" && endpoint.protocol !== "https:") {
    throw new TypeError("Offline views require an HTTP or HTTPS endpoint");
  }
  return JSON.stringify([
    endpoint.origin,
    db,
    module,
    nonempty(scope.account, "account ID"),
    scope.organization === undefined ? null : nonempty(scope.organization, "organization ID"),
  ]);
}

export function viewKey(version: string, name: string, serializedArgs: string): string {
  nonempty(version, "view version");
  // Work from the wire encoding. A getter or toJSON on the caller's arguments
  // must never run a second time and select a different view from the request.
  const args = JSON.parse(serializedArgs, (_key, value: unknown) => {
    if (value === null || typeof value !== "object" || Array.isArray(value)) return value;
    const record = value as Record<string, unknown>;
    // fromEntries creates own data properties, including "__proto__".
    return Object.fromEntries(
      Object.keys(record)
        .sort()
        .map((key) => [key, record[key]]),
    );
  });
  return JSON.stringify([version, name, args]);
}
