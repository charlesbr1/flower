import {
  createClient,
  type PageState,
  type PageNavigation,
  type FlowerClient,
} from "../../sdk/typescript/dist/index.js";

interface Parcel {
  id: string;
  priority: number;
  label: string;
}
interface Queries {
  route: {
    args: { org: string; driver: string };
    result: Parcel[];
    errors: unknown;
  };
}
function el(id: string): HTMLElement {
  const element = document.getElementById(id);
  if (!element) throw new Error("Missing element " + id);
  return element;
}
const input = (id: string) => el(id) as HTMLInputElement;
const button = (id: string) => el(id) as HTMLButtonElement;
let view: PageNavigation | undefined,
  client: FlowerClient<Queries, Record<never, never>> | undefined;
let display = 0;
const labels = {
  live: "Live",
  synchronizing: "Synchronizing",
  closed: "Closed",
  offline: "Offline",
  denied: "Access lost",
  error: "Unavailable",
};
function render(state: PageState<Parcel, unknown>) {
  const appliedAt = performance.now();
  const version = ++display;
  const page = state.status === "live" ? state.value : undefined;
  el("status").textContent = labels[state.status];
  el("status").title = "error" in state ? state.error.message : "";
  el("total").textContent = page?.total.toString() ?? "—";
  el("effective").textContent = page?.page.toString() ?? "—";
  el("pages").textContent = page?.pageCount.toString() ?? "—";
  el("revision").textContent = page?.revision.toString() ?? "—";
  const actions: [string, boolean | undefined, number | undefined][] = [
    ["first", page?.hasPrevious, 1],
    ["previous", page?.hasPrevious, page && page.page - 1],
    ["next", page?.hasNext, page && page.page + 1],
    ["last", page?.hasNext, page?.pageCount],
  ];
  for (const [id, enabled, target] of actions) {
    button(id).disabled = !enabled;
    el(id).onclick = () => {
      if (target !== undefined) view?.goTo(target);
    };
  }
  button("go").disabled = !page;
  const fragment = document.createDocumentFragment();
  for (const parcel of page?.rows ?? []) {
    const row = document.createElement("tr");
    for (const field of ["id", "priority", "label"] as const) {
      const cell = document.createElement("td");
      cell.textContent = String(parcel[field]);
      // Chromium can report the presentation timestamp of this visible changed label.
      if (field === "label" && page && parcel === page.rows[0])
        cell.setAttribute("elementtiming", "flower-page-" + page.revision.toString());
      row.append(cell);
    }
    fragment.append(row);
  }
  el("rows").replaceChildren(fragment);
  if (page)
    window.dispatchEvent(
      new CustomEvent("flower-page-applied", {
        detail: {
          page: page.page,
          revision: page.revision.toString(),
          total: page.total,
          at: appliedAt,
        },
      }),
    );
  if (page)
    requestAnimationFrame(() => {
      if (version === display)
        window.dispatchEvent(
          new CustomEvent("flower-page-rendered", {
            detail: {
              page: page.page,
              revision: page.revision.toString(),
              total: page.total,
              at: performance.now(),
            },
          }),
        );
    });
}
el("route").onsubmit = (event) => {
  event.preventDefault();
  view?.cancel();
  client?.invalidateIdentity();
  const credential = input("credential").value;
  client = createClient<Queries, Record<never, never>>({
    endpoint: new URL("/flower/", location.origin),
    db: "dispatch",
    module: "parcels",
    credentials: () => credential,
  });
  view = client.watchPage(
    "route",
    { org: input("org").value, driver: input("driver").value },
    { page: 1, pageSize: input("size").valueAsNumber },
    render,
  );
};
el("navigation").onsubmit = (event) => {
  event.preventDefault();
  view?.goTo(input("page").valueAsNumber);
};
el("size").onchange = () => {
  if (input("size").validity.valid) view?.resize(input("size").valueAsNumber);
};
for (const id of ["org", "driver", "credential"]) {
  el(id).oninput = () => {
    view?.cancel();
    client?.invalidateIdentity();
  };
}
window.addEventListener("pagehide", () => {
  view?.cancel();
  client?.invalidateIdentity();
});
