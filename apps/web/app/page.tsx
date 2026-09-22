const apiEndpoints = [
  { href: "/api/v1/health/live", label: "API liveness" },
  { href: "/api/v1/health/ready", label: "API readiness" },
  { href: "/api/v1/meta/version", label: "API version" },
];

export default function Home() {
  return (
    <main>
      <h1>Brazil Procurement Intelligence</h1>
      <p>Stage 1 foundation</p>
      <p>
        This is the repository foundation only. No procurement data is ingested
        or served yet.
      </p>
      <ul>
        {apiEndpoints.map((endpoint) => (
          <li key={endpoint.href}>
            <a href={endpoint.href}>{endpoint.label}</a> <code>{endpoint.href}</code>
          </li>
        ))}
      </ul>
    </main>
  );
}
