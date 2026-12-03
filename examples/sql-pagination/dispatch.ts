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
const body = el("rows") as HTMLTableSectionElement;
const visible = new Map<string, HTMLTableRowElement>();

function renderRows(parcels: readonly Parcel[], revision?: bigint) {
  const ids = new Set(parcels.map((parcel) => parcel.id));
  for (const [id, row] of visible) {
    if (!ids.has(id)) {
      row.remove();
      visible.delete(id);
    }
  }
  let next = body.firstElementChild;
  for (const [index, parcel] of parcels.entries()) {
    let row = visible.get(parcel.id);
    if (!row) {
      row = document.createElement("tr");
      row.insertCell().textContent = parcel.id;
      row.insertCell();
      row.insertCell();
      visible.set(parcel.id, row);
    }
    const priority = String(parcel.priority);
    if (row.cells[1].textContent !== priority) row.cells[1].textContent = priority;
    const label = row.cells[2];
    if (
      index === 0 &&
      revision !== undefined &&
      (!label.hasAttribute("elementtiming") || label.textContent !== parcel.label)
    ) {
      // Element Timing reports the first paint of an element. Give a changed
      // leading label a fresh cell while preserving the row and its siblings.
      const timed = document.createElement("td");
      timed.setAttribute("elementtiming", "flower-page-" + revision);
      timed.textContent = parcel.label;
      label.replaceWith(timed);
    } else {
      if (index !== 0 && label.hasAttribute("elementtiming"))
        label.removeAttribute("elementtiming");
      if (label.textContent !== parcel.label) label.textContent = parcel.label;
    }
    if (row !== next) body.insertBefore(row, next);
    next = row.nextElementSibling;
  }
}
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
  renderRows(page?.rows ?? [], page?.revision);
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
  if (!input("size").reportValidity()) return;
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
