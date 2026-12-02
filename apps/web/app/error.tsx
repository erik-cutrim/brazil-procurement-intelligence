"use client";

const COPY = {
  "pt-BR": {
    title: "Não foi possível carregar esta página",
    body: "A API não respondeu a tempo. Os dados não foram alterados; tente carregar de novo.",
    retry: "Carregar de novo",
  },
  en: {
    title: "This page could not be loaded",
    body: "The API did not answer in time. No data was changed; try loading it again.",
    retry: "Load again",
  },
};

export default function ErrorPage({ reset }: { error: Error; reset: () => void }) {
  // Error boundaries render on the client: the language is the one the layout set on <html>.
  const t = COPY[typeof document !== "undefined" && document.documentElement.lang === "en" ? "en" : "pt-BR"];
  return (
    <div className="stack">
      <h1>{t.title}</h1>
      <p>{t.body}</p>
      <p>
        <button className="button" style={{ borderRadius: 2 }} onClick={reset} type="button">
          {t.retry}
        </button>
      </p>
    </div>
  );
}
