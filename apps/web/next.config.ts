import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  // Self-contained server bundle used by the Docker image (infra/docker/web.Dockerfile).
  output: "standalone",
  reactStrictMode: true,
  poweredByHeader: false,
};

export default nextConfig;
