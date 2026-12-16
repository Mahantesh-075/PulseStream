import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "PulseStream | Real-Time Streaming Analytics & Lakehouse",
  description:
    "Omnichannel real-time operational command center powered by Redpanda, Bytewax, ClickHouse, and DuckDB Lakehouse.",
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    <html lang="en" className="dark">
      <body className="min-h-screen bg-[#070b14] text-slate-100 antialiased selection:bg-cyan-500/30 selection:text-cyan-200">
        {children}
      </body>
    </html>
  );
}

