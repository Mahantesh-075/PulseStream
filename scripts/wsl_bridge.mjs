import net from "net";
import { execSync } from "child_process";

let wslIp = "127.0.0.1";
try {
  const out = execSync("wsl -d Ubuntu hostname -I").toString().trim();
  wslIp = out.split(/\s+/)[0];
} catch (e) {
  console.error("Failed to detect WSL IP", e);
}

console.log(`[PulseStream Bridge] WSL2 IP detected: ${wslIp}`);

function bridgePort(port, label) {
  const server = net.createServer((clientSocket) => {
    const targetSocket = net.connect(port, wslIp);
    clientSocket.pipe(targetSocket);
    targetSocket.pipe(clientSocket);

    clientSocket.on("error", () => {});
    targetSocket.on("error", () => {});
  });

  server.on("error", (err) => {
    console.log(`[PulseStream Bridge] Port ${port} (${label}): ${err.code} (handled by system)`);
  });

  server.listen(port, "0.0.0.0", () => {
    console.log(`[PulseStream Bridge] Port ${port} (${label}) actively forwarding -> ${wslIp}:${port}`);
  });
}

bridgePort(8000, "FastAPI");
bridgePort(8080, "Redpanda Console");
bridgePort(8123, "ClickHouse");
bridgePort(9021, "MinIO Console");
bridgePort(3000, "Next.js Dashboard");
