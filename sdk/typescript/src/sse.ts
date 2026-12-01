/** Maximum bytes in one SSE event, including field names and comments. */
const MAX_EVENT_BYTES = 16 * 1024 * 1024;

export class InvalidEventStream extends Error {}

interface EventFrame {
  type: string;
  data: string;
}

// SSE field names and delimiters are ASCII. Values remain UTF-8 bytes.
function valueStart(block: Uint8Array, start: number, end: number, field: string) {
  const colon = start + field.length;
  if (colon > end || (colon < end && block[colon] !== 58)) return -1;
  for (let i = 0; i < field.length; i++) {
    if (block[start + i] !== field.charCodeAt(i)) return -1;
  }
  if (colon === end) return end;
  return block[colon + 1] === 32 ? colon + 2 : colon + 1;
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
    const block = this.block.subarray(0, this.length);
    const bom = this.firstBlock && block[0] === 0xef && block[1] === 0xbb && block[2] === 0xbf;
    this.firstBlock = false;
    this.length = this.lineStart = 0;
    let type = "message";
    let written = 0;
    let hasData = false;
    // Compact the data fields into the processed prefix of the same block.
    // Even millions of short lines need no array of per-line strings.
    try {
      for (let start = bom ? 3 : 0; start < block.length; ) {
        const end = block.indexOf(10, start); // push() terminates each stored line with LF.
        const data = valueStart(block, start, end, "data");
        if (data >= 0) {
          if (hasData) block[written++] = 10;
          block.copyWithin(written, data, end);
          written += end - data;
          hasData = true;
        } else {
          const event = valueStart(block, start, end, "event");
          if (event >= 0) type = this.decoder.decode(block.subarray(event, end));
        }
        start = end + 1;
      }
      if (hasData) return { type, data: this.decoder.decode(block.subarray(0, written)) };
    } catch {
      throw new InvalidEventStream("Watch event contains invalid UTF-8");
    }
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
  const decoder = new TextDecoder("utf-8", { fatal: true });
  function decode(chunk?: Uint8Array) {
    try {
      return decoder.decode(chunk, { stream: chunk !== undefined });
    } catch {
      throw new InvalidEventStream("Watch error contains invalid UTF-8");
    }
  }
  let length = 0;
  let text = "";
  for await (const chunk of readChunks(body, signal)) {
    length += chunk.byteLength;
    if (length > MAX_EVENT_BYTES) throw new InvalidEventStream("Watch error exceeds 16 MiB");
    text += decode(chunk);
  }
  return text + decode();
}
