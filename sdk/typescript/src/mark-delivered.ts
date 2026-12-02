import { type ActionSession, type ActionSnapshot, createActionQueue } from "./actions.js";
import { createClient } from "./client.js";
import type { Json } from "./json.js";
import type { OfflineSubscription } from "./offline-watch.js";

// Public subset of the routes guest. The pack test checks this signature against
// the generated manifest. A production app imports its own generated contract.
type Delivery = { parcel: string; intent: string; driver: string };
type Refusal = {
  code: "PARCEL_REASSIGNED" | "DRIVER_REQUIRED" | "DELIVERY_WRITE_FAILED";
  message: string;
  details?: Json;
};
export interface DeliveryMutations {
  mark_delivered: { args: { parcel: string; intent: string }; result: Delivery; errors: Refusal };
}
export interface DeliveryQueries {
  my_route: { args: Record<never, never>; result: string[]; errors: Json };
  delivery_proof: { args: { intent: string }; result: Delivery | null; errors: Json };
}

type Action = ActionSnapshot<"mark_delivered", Delivery, Refusal>;
export interface DeliveryScreenOptions {
  endpoint: string | URL;
  db: string;
  module: string;
  session: () => ActionSession | undefined;
  /** The sign-in flow aborts this signal before changing account or deployment. */
  signal: AbortSignal;
}

function element<K extends keyof HTMLElementTagNameMap>(tag: K, text = "") {
  const node = document.createElement(tag);
  node.textContent = text;
  return node;
}

/** Mount one account's route, local gestures and authorized reconciliation. */
export function mountDeliveryScreen(root: HTMLElement, options: DeliveryScreenOptions) {
  const session = options.session();
  if (!session || options.signal.aborted) throw new Error("Session requise");
  const scope = {
    account: session.account,
    ...(session.organization !== undefined && { organization: session.organization }),
  };
  let open = true;
  const notice = element("output");
  const route = element("ul");
  const updated = element("p");
  const actions = element("ul");
  const older = element("button", "Actions suivantes");
  const first = element("button", "Premières actions");
  root.replaceChildren(
    element("h2", "Ma tournée"),
    updated,
    route,
    element("h2", "Mes actions"),
    actions,
    first,
    older,
    notice,
  );
  const app = createClient<DeliveryQueries, DeliveryMutations>({
    endpoint: options.endpoint,
    db: options.db,
    module: options.module,
    credentials: () => options.session()?.credentials,
  });
  const queue = createActionQueue<DeliveryMutations>({
    ...options,
    contract: "routes-delivery-v1",
    onError: () => {
      notice.textContent = "Le journal local est indisponible.";
    },
  });
  let parcels: string[] = [];
  let page: Action[] = [];
  const heads = new Map<string, Action | undefined>();
  const stopHeads = new Map<string, () => void>();
  const recording = new Set<string>();
  let stop = () => {};
  let watch: OfflineSubscription<string[]> | undefined;
  function showError() {
    if (open) notice.textContent = "Opération interrompue. Consultez le journal local.";
  }
  function parcelOf(row: Action) {
    return row.argsJson ? (JSON.parse(row.argsJson) as { parcel?: string })?.parcel : undefined;
  }
  function label(row: Action) {
    if (row.status === "confirmed") return row.proof ? "Livraison vérifiée" : "Livraison confirmée";
    if (row.status === "rejected")
      return row.reason === "PARCEL_REASSIGNED"
        ? "Refusé · colis réaffecté"
        : `Refusé · ${row.reason}`;
    if (row.status === "retired") return "Classée sans livraison";
    if (row.status === "cancelled") return "Annulée sur cet appareil";
    if (row.status === "verify" || row.status === "blocked") return `À vérifier · ${row.reason}`;
    return row.status === "auth"
      ? "En attente de confirmation · reconnexion requise"
      : "En attente de confirmation";
  }
  async function checkProof(row: Action) {
    if (!row.intentId) return;
    const result = await app.query(
      "delivery_proof",
      { intent: row.intentId },
      { signal: options.signal },
    );
    if (!open) return;
    const proof = result.ok ? result.value : null;
    if (!proof || proof.intent !== row.intentId || proof.parcel !== parcelOf(row)) {
      notice.textContent = "Aucune preuve de livraison disponible pour ce geste.";
      return;
    }
    await queue.reconcile("mark_delivered", row.id, {
      actionId: row.id,
      state: "confirmed",
      value: proof,
      source: `routes.delivery_proof/${proof.intent}`,
    });
  }
  function render() {
    route.replaceChildren(
      ...parcels.map((parcel) => {
        const li = element("li", `${parcel} `);
        const pending = heads.get(parcel);
        if (pending) li.append(element("span", label(pending)));
        else {
          const button = element("button", "Marquer livré");
          button.disabled = !heads.has(parcel) || recording.has(parcel);
          button.onclick = async () => {
            if (recording.has(parcel)) return;
            recording.add(parcel);
            button.disabled = true;
            const intent = crypto.randomUUID();
            try {
              const action = await queue.enqueue(
                "mark_delivered",
                { parcel, intent },
                { intentId: intent, orderKey: parcel },
              );
              if (open) {
                notice.textContent = `${parcel} · En attente de confirmation`;
                if (action.status === "queued" && stopHeads.has(parcel)) heads.set(parcel, action);
                render();
              }
            } catch {
              showError();
            } finally {
              recording.delete(parcel);
              if (open) render();
            }
          };
          li.append(button);
        }
        return li;
      }),
    );
    actions.replaceChildren(
      ...page.map((row) => {
        const li = element("li", `${parcelOf(row) ?? row.id} · ${label(row)} `);
        if (row.certainty === "unknown" && row.intentId) {
          const button = element("button", "Rechercher la preuve de livraison");
          button.onclick = () => void checkProof(row).catch(showError);
          li.append(button);
        }
        return li;
      }),
    );
  }
  function openPage(after?: number) {
    stop();
    stop = queue.observePage({ limit: 32, ...(after !== undefined && { after }) }, (result) => {
      page = result.items;
      older.disabled = result.next === undefined;
      older.onclick = () => openPage(result.next);
      first.disabled = after === undefined;
      render();
    });
  }
  function openRoute() {
    watch?.cancel();
    watch = app.watchOffline(
      "my_route",
      {},
      {
        scope,
        version: "routes-v1",
        signal: options.signal,
        onState(view) {
          parcels = view.kind === "empty" ? [] : view.snapshot.value;
          for (const [parcel, stop] of stopHeads) {
            if (parcels.includes(parcel)) continue;
            stop();
            stopHeads.delete(parcel);
            heads.delete(parcel);
          }
          for (const parcel of parcels) {
            if (!stopHeads.has(parcel))
              stopHeads.set(
                parcel,
                queue.observeHead(parcel, (head) => {
                  heads.set(parcel, head);
                  render();
                }),
              );
          }
          updated.textContent =
            view.kind === "empty"
              ? "Aucune tournée enregistrée."
              : view.kind === "cached"
                ? `Dernière tournée enregistrée · ${new Date(view.confirmedAt).toLocaleString()}`
                : "Tournée confirmée par Flower";
          render();
        },
        onStorageError: showError,
      },
    );
  }
  first.onclick = () => openPage();
  openPage();
  openRoute();
  function close() {
    open = false;
    queue.lock();
    app.invalidateIdentity();
    watch?.cancel();
    for (const stopHead of stopHeads.values()) stopHead();
    stop();
    root.replaceChildren();
    options.signal.removeEventListener("abort", close);
  }
  options.signal.addEventListener("abort", close, { once: true });
  return {
    close,
    async credentialsChanged() {
      openRoute();
      await queue.credentialsChanged();
    },
    async logout() {
      close();
      await app.invalidateOfflineScope(scope);
    },
  };
}
