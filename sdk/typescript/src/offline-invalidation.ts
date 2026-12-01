/** Notifications clear idle screens. IndexedDB generations decide whether work may publish. */
interface Notice {
  scope: string;
  key?: string;
}

interface Listener extends Notice {
  clear(): void;
  recheck(): void;
}

const listeners = new Set<Listener>();
const channelName = "flower.offline-views.v1";
let channel: BroadcastChannel | undefined;

// A single opaque stamp also fences online-only delivery while IndexedDB is
// temporarily unreachable. It contains neither view keys nor account data.
const stampKey = "flower.offline-revocation.v1";

function newStamp() {
  return crypto.getRandomValues(new Uint32Array(4)).join("-");
}

export function revocationStamp(): string | undefined {
  try {
    const storage = globalThis.window?.localStorage;
    if (!storage) return undefined;
    let stamp = storage.getItem(stampKey);
    if (stamp === null) {
      stamp = newStamp();
      storage.setItem(stampKey, stamp);
    }
    return stamp;
  } catch {
    return undefined;
  }
}

export function markRevocation() {
  try {
    globalThis.window?.localStorage?.setItem(stampKey, newStamp());
  } catch {
    // At quota, removing the old stamp also invalidates holders of that stamp.
    try {
      globalThis.window?.localStorage?.removeItem(stampKey);
    } catch {
      /* Storage is disabled. */
    }
  }
}

function matching(notice: Notice) {
  return [...listeners].filter(
    (listener) =>
      listener.scope === notice.scope && (notice.key === undefined || listener.key === notice.key),
  );
}

function openChannel(): BroadcastChannel | undefined {
  try {
    if (typeof window !== "undefined" && typeof BroadcastChannel !== "undefined") {
      return new BroadcastChannel(channelName);
    }
  } catch {
    // Storage-restricted contexts can still use the online watch.
  }
  return undefined;
}

export function listen(listener: Listener) {
  if (listeners.size === 0) {
    channel = openChannel();
    if (channel) {
      channel.onmessage = ({ data }) => {
        if (typeof data?.scope !== "string") return;
        for (const other of matching(data)) other.recheck();
      };
    }
  }
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
    if (!listeners.size) {
      channel?.close();
      channel = undefined;
    }
  };
}

export function clearLocalScope(scope: string) {
  for (const listener of matching({ scope })) listener.clear();
}

export function announce(notice: Notice) {
  const sender = channel ?? openChannel();
  try {
    sender?.postMessage(notice);
  } finally {
    if (sender !== channel) sender?.close();
  }
  for (const listener of matching(notice)) listener.recheck();
}
