import {
  canAdmit,
  captureAdmission,
  recordErasure,
  stillCoordinated,
  withScopeLock,
} from "./offline-admission.js";
import {
  announce,
  clearLocalScope,
  listen,
  markRevocation,
  revocationStamp,
} from "./offline-invalidation.js";
import type { OfflineScope } from "./offline-key.js";
import { offlineStore, StaleView, type StoredView, type ViewLease } from "./offline-store.js";
import type { CallError } from "./protocol.js";
import { isWatchScopeChanged, type WatchOptions, type WatchSubscription } from "./watch.js";

export type OfflineView<T> =
  | { readonly kind: "empty" }
  | (({ readonly kind: "cached" } | { readonly kind: "confirmed" }) & StoredView<T>);

export interface OfflineWatchOptions<T, E> {
  scope: OfflineScope;
  version: string;
  onState: (state: OfflineView<T>) => void;
  onError?: (error: CallError<E>, reconnecting: boolean) => void;
  onStorageError?: (error: unknown) => void;
  signal?: AbortSignal;
}

export interface OfflineSubscription<T> {
  readonly latest: OfflineView<T> | undefined;
  cancel(): void;
}

export async function invalidateOfflineScope(scope: string): Promise<void> {
  markRevocation();
  const removal = withScopeLock(scope, "exclusive", async (locked) => {
    try {
      await offlineStore.invalidateScope(scope);
    } finally {
      announce({ scope });
      if (locked) await recordErasure(scope);
    }
  });
  clearLocalScope(scope);
  await removal;
}

export function startOfflineWatch<T, E>(
  scope: string,
  key: string,
  identity: AbortSignal,
  subscribe: (options: WatchOptions<T, E>, onAccessRefused: () => void) => WatchSubscription<T>,
  options: OfflineWatchOptions<T, E>,
  store = offlineStore,
): OfflineSubscription<T> {
  let active = true;
  let refused = false;
  let erasing: Promise<void> | undefined;
  let streamEnded = false;
  let received = false;
  let connected = false;
  let writing = false;
  let resetBaseline = false;
  let pending: StoredView<T> | undefined;
  let latest: OfflineView<T> | undefined;
  let watch: WatchSubscription<T> | undefined;
  let lease: ViewLease | undefined;
  let starting: Promise<void> | undefined;
  let unlisten: (() => void) | undefined;
  const stamp = revocationStamp();
  const admission = captureAdmission();

  function cancel() {
    active = false;
    if (!lease) pending = undefined;
    latest = undefined;
    watch?.cancel();
    unlisten?.();
    identity.removeEventListener("abort", clear);
    options.signal?.removeEventListener("abort", cancel);
  }

  function notify(callback: () => void) {
    try {
      callback();
    } catch (error) {
      cancel();
      queueMicrotask(() => {
        throw error;
      });
    }
  }

  function publish(state: OfflineView<T>) {
    latest = state;
    notify(() => options.onState(state));
  }

  function clear() {
    if (!active) return;
    pending = undefined;
    cancel();
    publish({ kind: "empty" });
  }

  function storageError(error: unknown) {
    if (active) notify(() => options.onStorageError?.(error));
  }

  async function recheck() {
    await starting; // An earlier notice can arrive while a new generation is being acquired.
    if (!active || refused) return;
    if (!lease) return clear();
    try {
      if (!(await store.current(lease))) clear();
    } catch (error) {
      storageError(error);
      clear();
    }
  }

  async function deliver(source: "disk" | "stream", effect: () => void) {
    let delay = 100;
    while (active && !refused) {
      if (!lease) {
        if (stamp !== revocationStamp()) clear();
        else effect();
        return;
      }
      let delivered = false;
      try {
        if (
          !(await store.ifCurrent(lease, () => {
            if (active && !refused) {
              delivered = true;
              effect();
            }
          }))
        )
          clear();
        return;
      } catch (error) {
        if (delay === 100) storageError(error);
        // A read transaction can abort after running the callback under its lock.
        // Retrying or falling back must never invoke that callback twice.
        if (delivered || !active || refused) return;
        // Never restore a disk result without its transactional generation check.
        if (source === "disk") {
          if (!received) publish({ kind: "empty" });
          return;
        }
        // While IndexedDB is unreachable, a live value can still be displayed
        // if no invalidation has occurred anywhere on this application origin.
        const current = revocationStamp();
        if (stamp !== current) return clear();
        if (stamp !== undefined) {
          effect();
          return;
        }
        // Both stores are unavailable. Keep consuming/coalescing the stream
        // while waiting for proof that its previously acquired lease still holds.
        await new Promise((resolve) => setTimeout(resolve, delay));
        delay = Math.min(delay * 2, 2000);
      }
    }
  }

  async function restore(show = () => !received) {
    let entry: StoredView<T> | undefined;
    try {
      if (lease) entry = await store.read<T>(lease);
    } catch (error) {
      if (error instanceof StaleView) return clear();
      storageError(error);
    }
    if (!active || refused || !show()) return;
    if (!entry) return publish({ kind: "empty" });
    const cached = entry;
    await deliver("disk", () => {
      if (show()) publish({ kind: "cached", ...cached });
    });
  }

  async function flush() {
    writing = true;
    try {
      // Leaving a view stops callbacks immediately. A full value already
      // received can finish saving under its original identity and generation.
      while (!identity.aborted && !refused && pending) {
        const entry = pending;
        pending = undefined;
        const reset = resetBaseline;
        resetBaseline = false;
        try {
          if (lease && !(await store.save(lease, entry, reset))) {
            if (active) await restore(() => !pending);
            continue;
          }
        } catch (error) {
          resetBaseline ||= reset;
          if (error instanceof StaleView) return clear();
          storageError(error);
        }
        await deliver("stream", () => {
          // Deliver each completed write in order, even while a newer one is
          // waiting. A steady stream must not starve the renderer.
          publish({ kind: connected ? "confirmed" : "cached", ...entry });
        });
      }
    } finally {
      writing = false;
      if (!active) pending = undefined;
    }
  }

  async function eraseRefused(wholeScope: boolean, locked: boolean) {
    const notice = wholeScope ? { scope } : { scope, key };
    // Component teardown after displaying the refusal cannot undo the erase.
    const currentStamp = () => !identity.aborted && stamp === revocationStamp();
    try {
      const removed = lease
        ? wholeScope
          ? await store.invalidateScope(scope, lease)
          : await store.invalidateView(lease)
        : await store.invalidateUnleased(scope, notice.key, currentStamp);
      if (!removed) return;
    } catch (cause) {
      storageError(cause);
    }
    markRevocation();
    announce(notice);
    if (locked) await recordErasure(scope, notice.key);
  }

  function beginRefusal(wholeScope: boolean) {
    if (!erasing) {
      refused = true;
      pending = undefined;
      erasing = withScopeLock(scope, "exclusive", (locked) => eraseRefused(wholeScope, locked));
      publish({ kind: "empty" });
    }
    return erasing;
  }

  async function reportRefusal(error: CallError<E>, wholeScope: boolean) {
    const completion = beginRefusal(wholeScope);
    watch?.cancel();
    await completion;
    if (active) {
      cancel();
      latest = { kind: "empty" };
      notify(() => options.onError?.(error, false));
    }
  }

  const observer: WatchOptions<T, E> = {
    onSnapshot(snapshot) {
      if (!active || refused || streamEnded) return;
      received = true;
      connected = true;
      // A coalesced reset still authorizes a lower revision for the next full value.
      resetBaseline ||= snapshot.reset;
      pending = { snapshot, confirmedAt: Date.now() };
      if (!writing) void flush();
    },
    onError(error, reconnecting) {
      if (!active || streamEnded) return;
      streamEnded = !reconnecting;
      const wholeScope = isWatchScopeChanged(error);
      if (
        refused ||
        wholeScope ||
        error.kind === "authorization" ||
        error.status === 401 ||
        error.status === 403
      ) {
        streamEnded = true;
        void reportRefusal(error, wholeScope);
        return;
      }
      connected = false;
      const last = latest;
      if (last?.kind === "confirmed") {
        void deliver("stream", () => {
          if (latest === last && !connected) publish({ ...last, kind: "cached" });
        });
      }
      notify(() => options.onError?.(error, reconnecting));
    },
  };

  async function start() {
    await withScopeLock(scope, "shared", async (locked) => {
      if (!active) return;
      if (locked && admission) {
        if (!(await canAdmit(admission, scope, key))) return clear();
        if (!active) return;
      } else if (stamp !== revocationStamp()) return clear();
      try {
        lease = await store.claim(scope, key);
      } catch (error) {
        storageError(error);
      }
      // A coordinated erase of this scope cannot overtake the claim. An
      // uncoordinated erase may have created a new generation in the meantime.
      if (locked && admission && lease) {
        if (!stillCoordinated(admission)) clear();
      } else if (stamp !== revocationStamp()) clear();
    });
    if (!active) return;
    // Acquire the session generation before the first request. The snapshot
    // and the (possibly much slower) payload read can then race independently.
    watch = subscribe(observer, () => {
      // The HTTP status confirms denial before the typed error body is available.
      if (active && !streamEnded) beginRefusal(false);
    });
    if (!active) watch.cancel();
    else if (!refused) void restore();
  }

  if (identity.aborted || options.signal?.aborted) cancel();
  else {
    unlisten = listen({
      scope,
      key,
      clear,
      recheck,
    });
    identity.addEventListener("abort", clear, { once: true });
    options.signal?.addEventListener("abort", cancel, { once: true });
    starting = start();
  }
  return {
    get latest() {
      return latest;
    },
    cancel,
  };
}
