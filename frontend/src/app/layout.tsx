import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "JINI // QUANT TERMINAL v2.0",
  description: "Autonomous High-Frequency Quant & Scalping Terminal",
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    <html lang="en" className="h-full antialiased" suppressHydrationWarning>
      <body
        suppressHydrationWarning
        className="min-h-full flex flex-col font-mono bg-slate-50 text-slate-900 selection:bg-sky-200 selection:text-slate-900"
      >
        {children}
      </body>
    </html>
  );
}
