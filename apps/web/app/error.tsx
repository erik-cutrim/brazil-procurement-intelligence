"use client";

export default function ErrorPage({ reset }: { error: Error; reset: () => void }) {
  return (
    <div className="stack">
      <h1>Não foi possível carregar esta página</h1>
      <p>A API não respondeu a tempo. Os dados não foram alterados; tente carregar de novo.</p>
      <p>
        <button className="button" style={{ borderRadius: 2 }} onClick={reset} type="button">
          Carregar de novo
        </button>
      </p>
    </div>
  );
}
