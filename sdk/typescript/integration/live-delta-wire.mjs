// Observe the release server's uncompressed SSE body at the forwarding socket.
// Count the event line, data field and blank terminator. Ignore heartbeats.
export function watchWire(retain = false) {
  const streams = [];
  function observe(path, response) {
    const frames = [];
    streams.push({ path, frames });
    let pending = Buffer.alloc(0);
    response.on("data", (chunk) => {
      pending = pending.length ? Buffer.concat([pending, chunk]) : chunk;
      let end = pending.indexOf("\n\n");
      while (end !== -1) {
        const firstLine = pending.subarray(0, pending.indexOf("\n")).toString();
        if (firstLine.startsWith("event:")) {
          frames.push({
            kind: firstLine.slice(6).trim(),
            bytes: end + 2,
            ...(retain && { text: pending.toString("utf8", 0, end + 2) }),
          });
        }
        pending = pending.subarray(end + 2);
        end = pending.indexOf("\n\n");
      }
    });
  }
  return { streams, observe };
}
