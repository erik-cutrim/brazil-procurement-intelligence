import type { Metadata } from "next";

import "./globals.css";

export const metadata: Metadata = {
  title: "Brazil Procurement Intelligence",
  description: "Brazil Procurement Intelligence — Stage 1 foundation.",
};

export default function RootLayout({ children }: LayoutProps<"/">) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  );
}
