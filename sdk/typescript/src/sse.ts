/** Maximum bytes in one SSE event, including field names and comments. */
const MAX_EVENT_BYTES = 16 * 1024 * 1024;

export class InvalidEventStream extends Error {}

interface EventFrame {
  type: string;
  data: string;
}

/** Buffer just the current block. Recognize CR, LF and CRLF before decoding so
 * split UTF-8 characters and a CRLF spanning two reads both survive intact. */
class EventParser {
  private block = new Uint8Array(1024);
  private length = 0;
  private lineStart = 0;
  private afterCR = false;
  private firstBlock = true;
  private readonly decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

  private reserve(count: number) {
    const needed = this.length + count;
    if (needed > MAX_EVENT_BYTES) throw new InvalidEventStream("Watch event exceeds 16 MiB");
    if (needed > this.block.length) {
      const larger = new Uint8Array(
        Math.min(MAX_EVENT_BYTES, Math.max(needed, this.block.length * 2)),
      );
      larger.set(this.block.subarray(0, this.length));
      this.block = larger;
    }
  }

  private append(bytes: Uint8Array) {
    this.reserve(bytes.length);
    this.block.set(bytes, this.length);
    this.length += bytes.length;
  }

  private dispatch(): EventFrame | undefined {
    let text: string;
    try {
      text = this.decoder.decode(this.block.subarray(0, this.length));
    } catch {
      throw new InvalidEventStream("Watch event contains invalid UTF-8");
    }
    if (this.firstBlock && text.startsWith("\ufeff")) text = text.slice(1);
    this.firstBlock = false;
    this.length = this.lineStart = 0;
    let type = "message";
    const data: string[] = [];
    for (const line of text.split("\n")) {
      const colon = line.indexOf(":");
      const name = colon < 0 ? line : line.slice(0, colon);
      if (name !== "event" && name !== "data") continue;
      let value = colon < 0 ? "" : line.slice(colon + 1);
      if (value.startsWith(" ")) value = value.slice(1);
      if (name === "event") type = value;
      else data.push(value);
    }
    if (data.length) return { type, data: data.join("\n") };
  }

  *push(chunk: Uint8Array): Generator<EventFrame> {
    let start = 0;
    for (let i = 0; i < chunk.length; i++) {
      const byte = chunk[i];
      if (this.afterCR) {
        this.afterCR = false;
        if (byte === 10) {
          start = i + 1;
          continue;
        }
      }
      if (byte !== 10 && byte !== 13) continue;
      this.append(chunk.subarray(start, i));
      this.afterCR = byte === 13;
      start = i + 1;
      if (this.length === this.lineStart) {
        const frame = this.dispatch();
        if (frame) yield frame;
      } else {
        this.reserve(1);
        this.block[this.length++] = 10;
        this.lineStart = this.length;
      }
    }
    this.append(chunk.subarray(start));
  }
}

async function* readChunks(body: ReadableStream<Uint8Array>, signal: AbortSignal) {
  const reader = body.getReader();
  const cancel = () => {
    void reader.cancel().catch(() => {});
  };
  signal.addEventListener("abort", cancel, { once: true });
  try {
    while (!signal.aborted) {
      // Flower sends a heartbeat every 15 seconds. A half-open TCP connection
      // may never produce EOF; use the same three-heartbeat bound as Rust.
      let stalled = false;
      const timer = setTimeout(() => {
        stalled = true;
        cancel();
      }, 45_000);
      const { value, done } = await reader.read().finally(() => clearTimeout(timer));
      if (stalled) throw new Error("No watch data or heartbeat for 45 seconds");
      if (done || signal.aborted) return;
      yield value;
    }
  } finally {
    signal.removeEventListener("abort", cancel);
    cancel();
    reader.releaseLock();
  }
}

export async function* readEvents(body: ReadableStream<Uint8Array>, signal: AbortSignal) {
  const parser = new EventParser();
  for await (const chunk of readChunks(body, signal)) {
    for (const frame of parser.push(chunk)) {
      if (signal.aborted) return;
      yield frame;
    }
  }
}

export async function readErrorText(body: ReadableStream<Uint8Array> | null, signal: AbortSignal) {
  if (!body) return "";
  const decoder = new TextDecoder();
  let length = 0;
  let text = "";
  for await (const chunk of readChunks(body, signal)) {
    length += chunk.byteLength;
    if (length > MAX_EVENT_BYTES) throw new InvalidEventStream("Watch error exceeds 16 MiB");
    text += decoder.decode(chunk, { stream: true });
  }
  return text + decoder.decode();
}
