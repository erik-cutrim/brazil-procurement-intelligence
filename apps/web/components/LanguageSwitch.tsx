"use client";

import { useRouter } from "next/navigation";
import { useOptimistic, useTransition } from "react";

import type { Locale } from "@/lib/i18n";

// Drawn, not emoji: Windows renders flag emoji as the letters "BR" and "US".
function FlagBrazil() {
  return (
    <svg className="flag" viewBox="0 0 20 14" width="20" height="14" aria-hidden="true">
      <rect width="20" height="14" fill="#009739" />
      <path d="M10 1.7 18.3 7 10 12.3 1.7 7Z" fill="#fedd00" />
      <circle cx="10" cy="7" r="3.05" fill="#012169" />
      <path d="M7.1 6.3c1.9-.4 4.1 0 5.8 1.1" fill="none" stroke="#fff" strokeWidth=".55" />
    </svg>
  );
}

function FlagUnitedStates() {
  const stripes = Array.from({ length: 6 }, (_, i) => (
    <rect key={i} y={((2 * i + 1) * 14) / 13} width="20" height={14 / 13} fill="#fff" />
  ));
  const stars = [1.3, 3.3, 5.3].flatMap((y) =>
    [1.3, 3.3, 5.3, 7.3].map((x) => <circle key={`${x}-${y}`} cx={x} cy={y} r=".38" fill="#fff" />),
  );
  return (
    <svg className="flag" viewBox="0 0 20 14" width="20" height="14" aria-hidden="true">
      <rect width="20" height="14" fill="#b31942" />
      {stripes}
      <rect width="8.6" height={(7 * 14) / 13} fill="#0a3161" />
      {stars}
    </svg>
  );
}

function persistLocale(locale: Locale) {
  document.cookie = `lang=${locale}; path=/; max-age=31536000; SameSite=Lax`;
}

/** Português ↔ English. The choice is kept in a cookie; the server renders the page in it. */
export function LanguageSwitch({
  locale,
  labels,
}: {
  locale: Locale;
  labels: { label: string; pt: string; en: string };
}) {
  const router = useRouter();
  const [pending, startTransition] = useTransition();
  // Moves the knob at once; the server render in the new language follows.
  const [shown, setShown] = useOptimistic(locale);
  const english = shown === "en";

  function toggle() {
    const next: Locale = english ? "pt-BR" : "en";
    persistLocale(next);
    startTransition(() => {
      setShown(next);
      router.refresh();
    });
  }

  return (
    <button
      type="button"
      role="switch"
      aria-checked={english}
      aria-busy={pending || undefined}
      className="lang-switch"
      title={`${labels.label}: ${english ? labels.en : labels.pt}`}
      onClick={toggle}
    >
      <span className="lang-side" data-active={!english}>
        <FlagBrazil />
        <span aria-hidden="true">PT</span>
      </span>
      <span className="lang-track" aria-hidden="true">
        <span className="lang-knob" />
      </span>
      <span className="lang-side" data-active={english}>
        <span aria-hidden="true">EN</span>
        <FlagUnitedStates />
      </span>
      <span className="visually-hidden">English</span>
    </button>
  );
}
